//! dsh-channel integration tests: a scripted in-process axum mock of the Mac
//! bridge ABI (CHANNEL-DSH 3.2). No Mac and no network: a fake token and an
//! in-process router on 127.0.0.1:0. Covers the adapter L1 surface: the receive
//! mapping and drop rules, ring dedupe, the store-and-forward send path (the
//! spool insert is the receipt, FIFO flush, keyed client ids, allowlist), and
//! the observable degradation rows (401 pause, unreachable bridge, flusher
//! backoff after a transiently failing pass, gap).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Json;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use kian_abi::seams::{ChannelAdapter, ChannelAttachment, ChannelDelivery, ChannelError};
use kian_ext_dsh_channel::spool::Spool;
use kian_ext_dsh_channel::{
    DEFAULT_BACKOFF_START, DEFAULT_MAX_TEXT_BYTES, DEFAULT_SPOOL_RETENTION, DshChannel, DshConfig,
    FLUSHER_BATCH,
};
use serde_json::{Value, json};

async fn wait_until<F: FnMut() -> bool>(mut cond: F, ms: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
    while tokio::time::Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[derive(Clone)]
struct BridgeMock {
    updates: Arc<Mutex<VecDeque<Value>>>,
    sends: Arc<Mutex<VecDeque<(StatusCode, Value)>>>,
    send_requests: Arc<Mutex<Vec<Value>>>,
    send_hold: Arc<Mutex<Duration>>,
    token: Arc<Mutex<String>>,
    unauthorized: Arc<Mutex<bool>>,
    update_queries: Arc<Mutex<Vec<String>>>,
    health: Value,
}

impl BridgeMock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            updates: Arc::new(Mutex::new(VecDeque::new())),
            sends: Arc::new(Mutex::new(VecDeque::new())),
            send_requests: Arc::new(Mutex::new(Vec::new())),
            send_hold: Arc::new(Mutex::new(Duration::ZERO)),
            token: Arc::new(Mutex::new("test-dsh-token".into())),
            unauthorized: Arc::new(Mutex::new(false)),
            update_queries: Arc::new(Mutex::new(Vec::new())),
            health: json!({
                "protocol": 1,
                "bridge_version": "0.1.0",
                "instance_id": "dsh-bridge-test",
                "database": {"ready": true, "generation": "g-1", "path": "/tmp/dsh.sqlite"},
                "conversations": ["main"],
                "retention": {"in_days": 7, "out_days": 7, "max_rows_per_direction": 1000},
                "queue": {"in_pending": 0, "out_pending": 0, "oldest_in_missing_since_ms": 0},
                "counters": {"in_total": 0, "out_total": 0, "deduplicated": 0, "gap_answers": 0}
            }),
        })
    }

    fn push_updates(&self, body: Value) {
        self.updates.lock().unwrap().push_back(body);
    }

    fn push_send(&self, status: StatusCode, body: Value) {
        self.sends.lock().unwrap().push_back((status, body));
    }

    fn hold_sends(&self, hold: Duration) {
        *self.send_hold.lock().unwrap() = hold;
    }

    fn reject_auth(&self) {
        *self.unauthorized.lock().unwrap() = true;
    }

    fn send_requests(&self) -> Vec<Value> {
        self.send_requests.lock().unwrap().clone()
    }

    fn update_queries(&self) -> Vec<String> {
        self.update_queries.lock().unwrap().clone()
    }

    async fn serve(self: &Arc<Self>) -> String {
        let app = axum::Router::new()
            .route("/v1/updates", axum::routing::get(updates_endpoint))
            .route("/v1/send", axum::routing::post(send_endpoint))
            .route("/v1/health", axum::routing::get(health_endpoint))
            .with_state(Arc::clone(self));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let addr = listener.local_addr().expect("mock addr");
        tokio::spawn(async move { axum::serve(listener, app).await.expect("mock serve") });
        format!("http://{addr}")
    }
}

fn check_auth(state: &BridgeMock, headers: &HeaderMap) -> bool {
    if *state.unauthorized.lock().unwrap() {
        return false;
    }
    headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == format!("Bearer {}", state.token.lock().unwrap()))
}

async fn updates_endpoint(
    State(state): State<Arc<BridgeMock>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if !check_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"ok": false}))).into_response();
    }
    let encoded = query
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    state.update_queries.lock().unwrap().push(encoded);
    let scripted = state.updates.lock().unwrap().pop_front();
    let since = query
        .get("since_seq")
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let body = scripted.unwrap_or_else(|| {
        json!({
            "protocol": 1,
            "generation": "g-1",
            "messages": [],
            "next_seq": since,
            "has_more": false,
            "gap": false
        })
    });
    Json(body).into_response()
}

async fn send_endpoint(
    State(state): State<Arc<BridgeMock>>,
    headers: HeaderMap,
    Json(request): Json<Value>,
) -> Response {
    if !check_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"ok": false}))).into_response();
    }
    let hold = *state.send_hold.lock().unwrap();
    if !hold.is_zero() {
        tokio::time::sleep(hold).await;
    }
    state.send_requests.lock().unwrap().push(request.clone());
    let scripted = state.sends.lock().unwrap().pop_front();
    let (status, body) = match scripted {
        Some(reply) => reply,
        None => (
            StatusCode::OK,
            json!({
                "protocol": 1,
                "ok": true,
                "message_id": request["client_id"].as_str().unwrap_or("unknown"),
                "seq": 1,
                "created_at_ms": 1_700_000_000_000u64,
                "deduplicated": false
            }),
        ),
    };
    (status, Json(body)).into_response()
}

async fn health_endpoint(State(state): State<Arc<BridgeMock>>, headers: HeaderMap) -> Response {
    if !check_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"ok": false}))).into_response();
    }
    Json(state.health.clone()).into_response()
}

fn channel_at(bridge_url: &str, topics: &[(&str, &str)]) -> DshChannel {
    let state_dir = std::env::temp_dir().join(format!("kian-dsh-it-{}", uuid::Uuid::new_v4()));
    channel_in(&state_dir, bridge_url, topics)
}

fn channel_in(state_dir: &Path, bridge_url: &str, topics: &[(&str, &str)]) -> DshChannel {
    let config = DshConfig::new(
        bridge_url,
        "test-dsh-token",
        topics
            .iter()
            .map(|(conversation, topic)| ((*conversation).to_string(), (*topic).to_string()))
            .collect(),
        state_dir.to_path_buf(),
    );
    DshChannel::new("dsh-main", config).expect("channel builds")
}

fn send_for(conversation: Option<&str>, text: &str) -> ChannelDelivery {
    let target = match conversation {
        Some(conversation) => json!({"conversation": conversation}),
        None => Value::Null,
    };
    ChannelDelivery {
        channel: "dsh-main".to_string(),
        target,
        content: json!(text),
        delivery_key: None,
        attachment: None,
    }
}

#[tokio::test]
async fn one_inbound_update_becomes_one_event() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    mock.push_updates(json!({
        "protocol": 1,
        "generation": "g-1",
        "messages": [
            {"seq": 1, "event_id": "evt-1", "conversation": "main", "text": "hello",
             "created_at_ms": 1_700_000_000_000u64},
            {"seq": 2, "event_id": "evt-2", "conversation": "other", "text": "ignored",
             "created_at_ms": 1_700_000_000_001u64}
        ],
        "next_seq": 3,
        "has_more": false,
        "gap": false
    }));
    let channel = channel_at(&url, &[("main", "dsh")]);
    let mut events = channel.subscribe();
    let event = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await
        .expect("an event arrives")
        .expect("one event");
    assert_eq!(event.channel, "dsh-main");
    assert_eq!(event.event_id, "evt-1");
    assert_eq!(event.topic.as_deref(), Some("dsh"));
    assert_eq!(event.sender, Some(json!({"id": "owner"})));
    assert_eq!(event.group, None);
    assert_eq!(event.payload["text"], "hello");
    assert_eq!(event.payload["conversation"], "main");
    assert_eq!(
        event.payload["reply_target"],
        json!({"conversation": "main"})
    );
    assert_eq!(event.ts_ms, 1_700_000_000_000);
    wait_until(|| channel.dropped_events() == 1, 2_000).await;
    assert_eq!(channel.dropped_events(), 1);
    channel.shutdown();
}

#[tokio::test]
async fn a_replayed_event_id_is_surfaced_once() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    mock.push_updates(json!({
        "protocol": 1,
        "generation": "g-1",
        "messages": [
            {"seq": 1, "event_id": "evt-1", "conversation": "main", "text": "hello",
             "created_at_ms": 1u64}
        ],
        "next_seq": 2,
        "has_more": false,
        "gap": false
    }));
    let channel = channel_at(&url, &[("main", "dsh")]);
    let mut events = channel.subscribe();
    let first = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await
        .expect("first event")
        .expect("event");
    assert_eq!(first.event_id, "evt-1");
    mock.push_updates(json!({
        "protocol": 1,
        "generation": "g-1",
        "messages": [
            {"seq": 1, "event_id": "evt-1", "conversation": "main", "text": "hello",
             "created_at_ms": 1u64}
        ],
        "next_seq": 2,
        "has_more": false,
        "gap": false
    }));
    let second = tokio::time::timeout(Duration::from_millis(600), events.next()).await;
    assert!(
        second.is_err(),
        "a replayed event id must not be surfaced twice"
    );
    channel.shutdown();
}

#[tokio::test]
async fn a_gap_is_counted_and_the_cursor_continues() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    mock.push_updates(json!({
        "protocol": 1,
        "generation": "g-2",
        "messages": [],
        "next_seq": 100,
        "has_more": false,
        "gap": true
    }));
    let channel = channel_at(&url, &[("main", "dsh")]);
    let _stream = channel.subscribe();
    wait_until(|| channel.gap_events() == 1, 3_000).await;
    assert_eq!(channel.gap_events(), 1);
    wait_until(
        || {
            mock.update_queries()
                .iter()
                .any(|query| query.contains("since_seq=100"))
        },
        3_000,
    )
    .await;
    assert!(
        mock.update_queries()
            .iter()
            .any(|query| query.contains("since_seq=100")),
        "the cursor continues from next_seq after a gap: {:?}",
        mock.update_queries()
    );
    channel.shutdown();
}

#[tokio::test]
async fn a_gap_rewinds_the_cursor_to_the_bridge_position() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    mock.push_updates(json!({
        "protocol": 1,
        "generation": "g-1",
        "messages": [
            {"seq": 5, "event_id": "evt-5", "conversation": "main", "text": "before",
             "created_at_ms": 1u64}
        ],
        "next_seq": 5,
        "has_more": false,
        "gap": false
    }));
    mock.push_updates(json!({
        "protocol": 1,
        "generation": "g-1",
        "messages": [],
        "next_seq": 2,
        "has_more": false,
        "gap": true
    }));
    mock.push_updates(json!({
        "protocol": 1,
        "generation": "g-1",
        "messages": [
            {"seq": 3, "event_id": "evt-3", "conversation": "main", "text": "after",
             "created_at_ms": 2u64}
        ],
        "next_seq": 3,
        "has_more": false,
        "gap": false
    }));
    let channel = channel_at(&url, &[("main", "dsh")]);
    let mut events = channel.subscribe();
    let first = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await
        .expect("first event")
        .expect("event");
    assert_eq!(first.event_id, "evt-5");
    wait_until(
        || {
            mock.update_queries()
                .iter()
                .any(|query| query.contains("since_seq=2"))
        },
        3_000,
    )
    .await;
    assert!(
        mock.update_queries()
            .iter()
            .any(|query| query.contains("since_seq=2")),
        "the cursor rewinds to the bridge position: {:?}",
        mock.update_queries()
    );
    let second = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await
        .expect("an event after the rewound cursor")
        .expect("event");
    assert_eq!(second.event_id, "evt-3");
    assert!(channel.gap_events() >= 1);
    channel.shutdown();
}

#[tokio::test]
async fn a_send_is_spooled_and_flushed_with_the_adapter_receipt() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    let channel = channel_at(&url, &[("main", "dsh")]);
    let receipt = channel
        .send(send_for(None, "hello from dsh"))
        .await
        .expect("send spools");
    assert!(
        receipt.message_id.starts_with("dsh/"),
        "got {}",
        receipt.message_id
    );
    wait_until(|| !mock.send_requests().is_empty(), 5_000).await;
    let requests = mock.send_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["protocol"], 1);
    assert_eq!(requests[0]["conversation"], "main");
    assert_eq!(requests[0]["text"], "hello from dsh");
    assert!(
        requests[0]["client_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    wait_until(|| channel.spool_count() == 0, 5_000).await;
    assert_eq!(channel.spool_count(), 0);
    channel.shutdown();
}

#[tokio::test]
async fn a_keyed_send_keeps_one_deterministic_client_id() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    mock.hold_sends(Duration::from_millis(1_000));
    let channel = channel_at(&url, &[("main", "dsh")]);
    let mut keyed = send_for(None, "once");
    keyed.delivery_key = Some("reply-1".to_string());
    let first = channel
        .send(keyed.clone())
        .await
        .expect("first send spools");
    let second = channel
        .send(keyed)
        .await
        .expect("second send is the same keyed row");
    assert_eq!(first.message_id, second.message_id);
    assert!(
        first.message_id.starts_with("dsh/key:"),
        "got {}",
        first.message_id
    );
    wait_until(|| !mock.send_requests().is_empty(), 5_000).await;
    let requests = mock.send_requests();
    assert_eq!(
        requests.len(),
        1,
        "the keyed row is one delivery: {requests:?}"
    );
    let client_id = requests[0]["client_id"].as_str().expect("client id");
    assert_eq!(first.message_id, format!("dsh/{client_id}"));
    channel.shutdown();
}

#[tokio::test]
async fn an_unknown_target_is_refused_before_the_spool() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    let channel = channel_at(&url, &[("main", "dsh")]);
    let error = channel
        .send(send_for(Some("other"), "hello"))
        .await
        .expect_err("refused");
    match error {
        ChannelError::DeliveryFailed(detail) => {
            assert!(
                detail.contains("allowlist"),
                "the refusal names the allowlist: {detail}"
            );
        }
        other => panic!("expected DeliveryFailed, got {other:?}"),
    }
    assert_eq!(channel.spool_count(), 0);
    assert!(mock.send_requests().is_empty());
    channel.shutdown();
}

#[tokio::test]
async fn an_ambiguous_target_is_required() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    let channel = channel_at(&url, &[("main", "dsh"), ("work", "dsh")]);
    let error = channel
        .send(send_for(None, "hello"))
        .await
        .expect_err("refused");
    assert!(matches!(error, ChannelError::DeliveryFailed(_)));
    assert_eq!(channel.spool_count(), 0);
    channel.shutdown();
}

#[tokio::test]
async fn an_attachment_delivery_is_refused() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    let channel = channel_at(&url, &[("main", "dsh")]);
    let mut delivery = send_for(None, "hello");
    delivery.attachment = Some(ChannelAttachment {
        media_type: "image/png".to_string(),
        bytes: vec![1, 2, 3],
    });
    let error = channel.send(delivery).await.expect_err("refused");
    assert!(matches!(error, ChannelError::DeliveryFailed(_)));
    assert_eq!(channel.spool_count(), 0);
    channel.shutdown();
}

#[tokio::test]
async fn an_oversized_text_is_refused_before_the_spool() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    let channel = channel_at(&url, &[("main", "dsh")]);
    let oversized = "x".repeat(DEFAULT_MAX_TEXT_BYTES + 1);
    let error = channel
        .send(send_for(None, &oversized))
        .await
        .expect_err("refused");
    match error {
        ChannelError::DeliveryFailed(detail) => {
            assert!(
                detail.contains("max_text_bytes"),
                "the refusal names the cap: {detail}"
            );
        }
        other => panic!("expected DeliveryFailed, got {other:?}"),
    }
    assert_eq!(channel.spool_count(), 0);
    channel.shutdown();
}

#[tokio::test]
async fn a_store_and_forward_receipt_survives_an_unreachable_bridge() {
    let channel = channel_at("http://127.0.0.1:1", &[("main", "dsh")]);
    let receipt = channel
        .send(send_for(None, "queued while the bridge is down"))
        .await
        .expect("the spool insert is the durability point");
    assert!(receipt.message_id.starts_with("dsh/"));
    wait_until(|| channel.spool_count() == 1, 5_000).await;
    assert_eq!(channel.spool_count(), 1);
    channel.shutdown();
}

#[tokio::test]
async fn a_transiently_failing_flush_pass_backs_off_before_the_next_batch() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    for _ in 0..FLUSHER_BATCH {
        mock.push_send(StatusCode::SERVICE_UNAVAILABLE, json!({"ok": false}));
    }
    // The rows are spooled before the channel exists: send() starts the flush
    // driver, and a driver that races the spooling drains a partial first batch.
    let state_dir = std::env::temp_dir().join(format!("kian-dsh-it-{}", uuid::Uuid::new_v4()));
    let spool = Spool::open(&state_dir, DEFAULT_SPOOL_RETENTION).expect("spool opens");
    let created_at_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis() as u64;
    for index in 0..(FLUSHER_BATCH * 2) {
        spool
            .insert(
                &format!("cid-{index}"),
                "main",
                "pending",
                created_at_ms + index as u64,
            )
            .expect("row spools");
    }
    drop(spool);
    let channel = channel_in(&state_dir, &url, &[("main", "dsh")]);
    let _stream = channel.subscribe();

    wait_until(|| mock.send_requests().len() >= FLUSHER_BATCH, 5_000).await;
    let after_first_pass = mock.send_requests().len();
    tokio::time::sleep(DEFAULT_BACKOFF_START / 2).await;
    let mid_backoff = mock.send_requests().len();
    assert_eq!(
        after_first_pass, FLUSHER_BATCH,
        "the first pass drains exactly one batch: {after_first_pass} sends"
    );
    assert_eq!(
        mid_backoff, FLUSHER_BATCH,
        "the next batch must wait out the pass backoff: {mid_backoff} sends"
    );

    wait_until(|| mock.send_requests().len() >= FLUSHER_BATCH * 3, 5_000).await;
    wait_until(|| channel.spool_count() == 0, 5_000).await;
    assert_eq!(
        mock.send_requests().len(),
        FLUSHER_BATCH * 3,
        "the backoff ends, the retry succeeds and the clean pass needs no further wait"
    );
    assert_eq!(channel.spool_count(), 0, "every row drains");
    channel.shutdown();
}

#[tokio::test]
async fn a_bridge_that_refuses_the_token_pauses_the_driver() {
    let mock = BridgeMock::new();
    let url = mock.serve().await;
    mock.reject_auth();
    let channel = channel_at(&url, &[("main", "dsh")]);
    let _stream = channel.subscribe();
    wait_until(|| channel.paused(), 5_000).await;
    assert!(channel.paused());
    assert!(
        channel
            .paused_reason()
            .is_some_and(|reason| reason.contains("unauthorized")),
        "the pause names the token: {:?}",
        channel.paused_reason()
    );
    channel.shutdown();
}

#[tokio::test]
async fn a_state_dir_that_is_a_file_fails_assembly() {
    let file = std::env::temp_dir().join(format!("kian-dsh-file-{}", uuid::Uuid::new_v4()));
    std::fs::write(&file, b"not a directory").expect("write file");
    let config = DshConfig::new(
        "http://127.0.0.1:7421",
        "token",
        BTreeMap::from([("main".to_string(), "dsh".to_string())]),
        file,
    );
    let error = match DshChannel::new("dsh-main", config) {
        Ok(_) => panic!("assembly must refuse a state_dir that is a file"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("state_dir"),
        "the refusal names state_dir: {error}"
    );
}
