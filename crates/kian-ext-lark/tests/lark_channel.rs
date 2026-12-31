//! The out-of-tree lark transport integration tests (ADR-101): a scripted
//! in-process HTTP mock serving canned Feishu open-API responses (token, chat
//! history, send) — zero credentials, zero network. The history endpoint
//! pages a chat's messages like the real API does (`sort_type`, `page_size`,
//! `page_token`) and records every query as the adapter sent it. The adapter
//! is the same one the kernel used to ship; the kernel keeps only the seam
//! and the admission/dedupe/receipt semantics that the transport rides on.
//!
//! The live smoke test at the bottom is env-gated
//! (`KIAN_LARK_APP_ID`/`KIAN_LARK_APP_SECRET`) and `#[ignore]`d out of CI.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use axum::Json;
use axum::extract::{Query, State};
use futures::StreamExt;
use kian_abi::seams::{ChannelAdapter, ChannelDelivery};
use kian_ext_lark::{DEFAULT_API_BASE, LarkChannel, LarkConfig};
use serde_json::{Value, json};

// ---------------------------------------------------------------------------
// The scripted Feishu mock: an in-process axum server with mutable
// canned state (no credentials — the "token" is a fixture string).
// ---------------------------------------------------------------------------

struct FeishuMock {
    /// Chat id → its history, in chronological order (oldest first; the
    /// real API's ordering). Served on every poll until the test mutates
    /// it — history, not a queue.
    chats: Mutex<BTreeMap<String, Vec<Value>>>,
    /// Every history GET as the adapter sent it, in arrival order.
    history_queries: Mutex<Vec<HistoryQuery>>,
    /// What the send endpoint "accepted": (receive_id_type, body).
    sent: Mutex<Vec<(String, Value)>>,
    /// The (code, msg) the send endpoint rejects with, when set.
    send_reject: Mutex<Option<(i64, String)>>,
    /// The (code, msg) the token endpoint rejects with, when set.
    token_reject: Mutex<Option<(i64, String)>>,
    token_calls: Mutex<u64>,
    /// The `User-Agent` of every request the token/history/send
    /// endpoints saw (the check applied to lark too).
    user_agents: Mutex<Vec<String>>,
}

impl FeishuMock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            chats: Mutex::new(BTreeMap::new()),
            history_queries: Mutex::new(Vec::new()),
            sent: Mutex::new(Vec::new()),
            send_reject: Mutex::new(None),
            token_reject: Mutex::new(None),
            token_calls: Mutex::new(0),
            user_agents: Mutex::new(Vec::new()),
        })
    }

    /// The `User-Agent` of every captured request, in arrival order.
    fn user_agents(&self) -> Vec<String> {
        self.user_agents.lock().unwrap().clone()
    }

    fn put_message(&self, chat_id: &str, message: Value) {
        self.chats
            .lock()
            .unwrap()
            .entry(chat_id.to_string())
            .or_default()
            .push(message);
    }

    fn reject_sends_with(&self, code: i64, msg: &str) {
        *self.send_reject.lock().unwrap() = Some((code, msg.to_string()));
    }

    fn reject_tokens_with(&self, code: i64, msg: &str) {
        *self.token_reject.lock().unwrap() = Some((code, msg.to_string()));
    }

    fn token_calls(&self) -> u64 {
        *self.token_calls.lock().unwrap()
    }

    /// The history GETs so far, in arrival order.
    fn history_queries(&self) -> Vec<HistoryQuery> {
        self.history_queries.lock().unwrap().clone()
    }

    /// How many history GETs since `since` (an earlier
    /// `history_queries().len()`) paged past the newest page.
    fn paged_requests_since(&self, since: usize) -> usize {
        self.history_queries()[since..]
            .iter()
            .filter(|query| query.page_token.is_some())
            .count()
    }

    /// How many history GETs arrived since `since`.
    fn requests_since(&self, since: usize) -> usize {
        self.history_queries().len() - since
    }

    async fn serve(self: Arc<Self>) -> String {
        let app = axum::Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                axum::routing::post(token_endpoint),
            )
            .route(
                "/open-apis/im/v1/messages",
                axum::routing::get(history_endpoint).post(send_endpoint),
            )
            .with_state(self);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let addr = listener.local_addr().expect("mock addr");
        tokio::spawn(async move { axum::serve(listener, app).await.expect("mock serve") });
        format!("http://{addr}")
    }
}

async fn token_endpoint(
    State(state): State<Arc<FeishuMock>>,
    headers: axum::http::HeaderMap,
) -> Json<Value> {
    *state.token_calls.lock().unwrap() += 1;
    state.user_agents.lock().unwrap().push(
        headers
            .get("user-agent")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string(),
    );
    if let Some((code, msg)) = state.token_reject.lock().unwrap().clone() {
        return Json(json!({"code": code, "msg": msg}));
    }
    Json(json!({
        "code": 0,
        "msg": "ok",
        "tenant_access_token": "t-mock",
        "expire": 7200,
    }))
}

/// One history GET as the adapter sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HistoryQuery {
    sort_type: Option<String>,
    page_token: Option<String>,
    page_size: Option<String>,
}

async fn history_endpoint(
    State(state): State<Arc<FeishuMock>>,
    Query(query): Query<HashMap<String, String>>,
    headers: axum::http::HeaderMap,
) -> Json<Value> {
    state.user_agents.lock().unwrap().push(
        headers
            .get("user-agent")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string(),
    );
    state.history_queries.lock().unwrap().push(HistoryQuery {
        sort_type: query.get("sort_type").cloned(),
        page_token: query.get("page_token").cloned(),
        page_size: query.get("page_size").cloned(),
    });
    // Served in the requested order: `ByCreateTimeAsc` (the API's
    // default) oldest-first, anything else newest-first. The page
    // token is an offset into that order (opaque on the wire, an
    // integer here so tests can read the walk).
    let chat_id = query.get("container_id").cloned().unwrap_or_default();
    let page_size: usize = query
        .get("page_size")
        .and_then(|size| size.parse().ok())
        .unwrap_or(50)
        .clamp(1, 50);
    let offset: usize = query
        .get("page_token")
        .and_then(|token| token.parse().ok())
        .unwrap_or(0);
    let mut history = state
        .chats
        .lock()
        .unwrap()
        .get(&chat_id)
        .cloned()
        .unwrap_or_default();
    if query.get("sort_type").map(String::as_str) != Some("ByCreateTimeAsc") {
        history.reverse();
    }
    let items: Vec<Value> = history
        .iter()
        .skip(offset)
        .take(page_size)
        .cloned()
        .collect();
    let has_more = offset + items.len() < history.len();
    let next = (offset + items.len()).to_string();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": {"items": items, "has_more": has_more, "page_token": next},
    }))
}

async fn send_endpoint(
    State(state): State<Arc<FeishuMock>>,
    Query(query): Query<HashMap<String, String>>,
    headers: axum::http::HeaderMap,
    body: Json<Value>,
) -> Json<Value> {
    state.user_agents.lock().unwrap().push(
        headers
            .get("user-agent")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string(),
    );
    if let Some((code, msg)) = state.send_reject.lock().unwrap().clone() {
        return Json(json!({"code": code, "msg": msg}));
    }
    let receive_id_type = query.get("receive_id_type").cloned().unwrap_or_default();
    state.sent.lock().unwrap().push((receive_id_type, body.0));
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": {"message_id": "om_sent_1"},
    }))
}

fn user_message(message_id: &str, chat_id: &str, text: &str) -> Value {
    json!({
        "message_id": message_id,
        "chat_id": chat_id,
        "msg_type": "text",
        "create_time": "1730000000",
        "deleted": false,
        "sender": {
            "id": "ou_sender",
            "id_type": "open_id",
            "sender_type": "user",
            "name": "Yifei"
        },
        "content": json!({"text": text}).to_string(),
    })
}

fn app_message(message_id: &str, chat_id: &str) -> Value {
    json!({
        "message_id": message_id,
        "chat_id": chat_id,
        "sender": {"id": "cli_mock", "id_type": "app_id", "sender_type": "app"},
        "content": "{\"text\":\"the bot's own reply\"}",
    })
}

fn lark_config(base: &str, topics: &[(&str, &str)]) -> LarkConfig {
    LarkConfig {
        app_id: "cli_mock".into(),
        app_secret: "mock-secret".into(),
        api_base: base.to_string(),
        topics: topics
            .iter()
            .map(|(c, t)| ((*c).to_string(), (*t).to_string()))
            .collect(),
        poll_interval: Duration::from_millis(20),
    }
}

/// The macOS system proxy intercepts localhost (AGENTS.md gotcha).
fn force_no_proxy() {
    unsafe {
        std::env::set_var("NO_PROXY", "127.0.0.1,localhost");
        std::env::set_var("no_proxy", "127.0.0.1,localhost");
    }
}

/// Reads the stream until it stays quiet for `quiet`, returning the
/// event ids in arrival order.
async fn drain_until_quiet(
    stream: &mut futures::stream::BoxStream<'static, kian_abi::seams::ChannelEvent>,
    quiet: Duration,
) -> Vec<String> {
    let mut ids = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(quiet, stream.next()).await {
        ids.push(event.event_id);
    }
    ids
}

#[tokio::test]
async fn receive_maps_feishu_history_to_channel_events() {
    force_no_proxy();
    let mock = FeishuMock::new();
    mock.put_message("oc_chat1", user_message("om_1", "oc_chat1", "build broken"));
    // An unmapped second chat is never polled (its messages never surface).
    mock.put_message("oc_other", user_message("om_x", "oc_other", "noise"));
    let base = mock.clone().serve().await;

    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");
    let mut stream = channel.subscribe();
    let event = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("event within 5s")
        .expect("stream open");

    // The full mapping contract: channel, idempotency key, topic from
    // the mapping table, chat id → group, sender object, verbatim
    // payload, API create_time → ts_ms.
    assert_eq!(event.channel, "lark");
    assert_eq!(event.event_id, "om_1");
    assert_eq!(event.topic.as_deref(), Some("ci"));
    assert_eq!(event.group.as_deref(), Some("oc_chat1"));
    assert_eq!(
        event.sender,
        Some(json!({
            "id": "ou_sender",
            "id_type": "open_id",
            "sender_type": "user",
            "name": "Yifei"
        }))
    );
    assert_eq!(
        event.payload.get("content").and_then(Value::as_str),
        Some("{\"text\":\"build broken\"}")
    );
    assert_eq!(event.ts_ms, 1_730_000_000_000);

    // The unmapped chat's message never arrives.
    let none = tokio::time::timeout(Duration::from_millis(200), stream.next()).await;
    assert!(none.is_err() || none.unwrap().is_none());
}

#[tokio::test]
async fn event_id_idempotency_across_polls_and_subscribers() {
    force_no_proxy();
    let mock = FeishuMock::new();
    // The same message id stays in the history across polls (Feishu
    // serves history, not a queue) — it must surface exactly once.
    mock.put_message("oc_chat1", user_message("om_dup", "oc_chat1", "again"));
    let base = mock.clone().serve().await;

    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");
    let mut s1 = channel.subscribe();
    let mut s2 = channel.subscribe();

    let first = tokio::time::timeout(Duration::from_secs(5), s1.next())
        .await
        .expect("first within 5s")
        .expect("s1 open");
    assert_eq!(first.event_id, "om_dup");
    let second = tokio::time::timeout(Duration::from_secs(5), s2.next())
        .await
        .expect("second within 5s")
        .expect("s2 open");
    assert_eq!(second.event_id, "om_dup");

    // Both streams now stay quiet across further poll ticks: the
    // adapter-side dedupe (and admission's durable event_id guard
    // downstream) means one row per event, never two.
    for stream in [&mut s1, &mut s2] {
        let none = tokio::time::timeout(Duration::from_millis(250), stream.next()).await;
        assert!(
            none.is_err() || none.unwrap().is_none(),
            "the same message id must not resurface on later polls"
        );
    }

    // A genuinely new message id surfaces on the next tick.
    mock.put_message("oc_chat1", user_message("om_new", "oc_chat1", "fresh"));
    let fresh = tokio::time::timeout(Duration::from_secs(5), s1.next())
        .await
        .expect("fresh within 5s")
        .expect("s1 open");
    assert_eq!(fresh.event_id, "om_new");
}

#[tokio::test]
async fn app_sent_and_recalled_messages_never_surface() {
    force_no_proxy();
    let mock = FeishuMock::new();
    mock.put_message("oc_chat1", user_message("om_ok", "oc_chat1", "hello"));
    mock.put_message(
        "oc_chat1",
        json!({
            "message_id": "om_self",
            "chat_id": "oc_chat1",
            "sender": {"id": "cli_mock", "id_type": "app_id", "sender_type": "app"},
            "content": "{\"text\":\"the bot's own reply\"}",
        }),
    );
    mock.put_message(
        "oc_chat1",
        json!({
            "message_id": "om_gone",
            "chat_id": "oc_chat1",
            "deleted": true,
            "sender": {"sender_type": "user"},
        }),
    );
    let base = mock.clone().serve().await;

    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");
    let mut stream = channel.subscribe();
    let event = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("an event within 5s")
        .expect("stream open");
    // The only surfacing message is the genuine user one.
    assert_eq!(event.event_id, "om_ok");
    let none = tokio::time::timeout(Duration::from_millis(250), stream.next()).await;
    assert!(none.is_err() || none.unwrap().is_none());
}

#[tokio::test]
async fn poll_failures_are_honest_but_not_fatal() {
    force_no_proxy();
    let mock = FeishuMock::new();
    // The token endpoint rejects everything: the poll loop must log
    // and keep trying (a later recovery picks the messages up).
    mock.reject_tokens_with(99991663, "token stale");
    mock.put_message("oc_chat1", user_message("om_1", "oc_chat1", "hi"));
    let base = mock.clone().serve().await;

    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");
    let mut stream = channel.subscribe();
    let none = tokio::time::timeout(Duration::from_millis(150), stream.next()).await;
    assert!(none.is_err() || none.unwrap().is_none());
    assert!(mock.token_calls() >= 1, "the poll loop did try the token");

    // Recovery: the token endpoint heals and the message surfaces.
    *mock.token_reject.lock().unwrap() = None;
    let healed = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("event after token recovery")
        .expect("stream open");
    assert_eq!(healed.event_id, "om_1");
}

// ---------------------------------------------------------------------------
// The history walk: newest page first, stops at the first all-seen page.
// ---------------------------------------------------------------------------

/// A chat with more history than one walk can read (33 pages against
/// the 32-page bound) stays reachable: the walk reads the *newest*
/// window — never the oldest 1600 — and emits it in chronological
/// order. Once that window is seen, a quiet tick costs exactly one
/// page; a new message costs two (the boundary page plus the all-seen
/// page under it), and then the newest message surfaces.
#[tokio::test]
async fn poll_reads_the_newest_window_and_steady_state_costs_one_page() {
    force_no_proxy();
    let mock = FeishuMock::new();
    for n in 1..=1650 {
        mock.put_message(
            "oc_chat1",
            user_message(&format!("om_{n:04}"), "oc_chat1", "backlog"),
        );
    }
    let base = mock.clone().serve().await;
    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");
    let mut stream = channel.subscribe();

    // The backlog tick: whatever the bounded subscriber queue kept is
    // in chronological order and starts at the oldest message of the
    // newest window (om_0051), not at om_0001.
    let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the backlog within 5s")
        .expect("stream open");
    let mut ids = vec![first.event_id];
    ids.extend(drain_until_quiet(&mut stream, Duration::from_millis(150)).await);
    assert!(ids.len() >= 2, "the backlog surfaced: {ids:?}");
    assert_eq!(ids[0], "om_0051");
    assert!(
        ids.windows(2).all(|pair| pair[0] < pair[1]),
        "chronological order, got {ids:?}"
    );

    // The first tick walked exactly the 32 newest pages, newest first,
    // 50 per page, and never asked for the 33rd.
    let queries = mock.history_queries();
    assert!(queries.len() >= 32, "at least one full walk: {queries:?}");
    for (page, query) in queries[..32].iter().enumerate() {
        assert_eq!(query.sort_type.as_deref(), Some("ByCreateTimeDesc"));
        assert_eq!(query.page_size.as_deref(), Some("50"));
        let expected = (page > 0).then(|| (page * 50).to_string());
        assert_eq!(query.page_token, expected, "page {page}: {query:?}");
    }

    // Steady state: every tick reads the newest page, finds it seen,
    // and stops — one request per tick, none past the first page.
    let before = mock.history_queries().len();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        mock.requests_since(before) >= 3,
        "ticks ran while nothing changed"
    );
    let steady = mock.history_queries()[before..].to_vec();
    assert_eq!(
        mock.paged_requests_since(before),
        0,
        "a quiet tick never pages past the newest page: {steady:?}"
    );

    // A new message past the bound surfaces, and only the tick that
    // found it read a second page.
    let before = mock.history_queries().len();
    mock.put_message("oc_chat1", user_message("om_1651", "oc_chat1", "fresh"));
    let fresh = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("fresh within 5s")
        .expect("stream open");
    assert_eq!(fresh.event_id, "om_1651");
    let after = mock.history_queries()[before..].to_vec();
    assert!(
        after.iter().any(|query| query.page_token.is_none()),
        "the tick started at the newest page: {after:?}"
    );
    assert_eq!(
        mock.paged_requests_since(before),
        1,
        "one boundary page, then an all-seen page: {after:?}"
    );
}

/// The newest page holding nothing surfacing (a wall of the app's own
/// replies) is not an all-seen page: the walk keeps going and the user
/// message behind it surfaces. Steady state then reads that page plus
/// the all-seen page under it — two pages per tick, never more.
#[tokio::test]
async fn a_page_of_only_app_replies_does_not_end_the_walk() {
    force_no_proxy();
    let mock = FeishuMock::new();
    mock.put_message(
        "oc_chat1",
        user_message("om_user", "oc_chat1", "behind the wall"),
    );
    for n in 0..50 {
        mock.put_message(
            "oc_chat1",
            app_message(&format!("om_bot_{n:02}"), "oc_chat1"),
        );
    }
    let base = mock.clone().serve().await;
    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");
    let mut stream = channel.subscribe();
    let event = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("an event within 5s")
        .expect("stream open");
    assert_eq!(event.event_id, "om_user");
    let none = tokio::time::timeout(Duration::from_millis(150), stream.next()).await;
    assert!(none.is_err() || none.unwrap().is_none());

    let before = mock.history_queries().len();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let steady = &mock.history_queries()[before..];
    let newest_pages = steady.iter().filter(|q| q.page_token.is_none()).count();
    assert!(newest_pages >= 3, "ticks ran: {steady:?}");
    assert_eq!(
        newest_pages,
        steady.len() - newest_pages,
        "two pages per tick: {steady:?}"
    );
    assert!(
        steady
            .iter()
            .all(|q| q.page_token.as_deref().is_none_or(|t| t == "50")),
        "never past the all-seen page: {steady:?}"
    );
}

// ---------------------------------------------------------------------------
// Send (honest receipts only).
// ---------------------------------------------------------------------------

/// (the lark half of the check): every request the adapter
/// puts on the wire (tenant-token POST, history GET, send POST)
/// carries a `kian/…` User-Agent — Feishu tolerates a missing one
/// today, but the adapter must not depend on that.
#[tokio::test]
async fn every_request_carries_a_user_agent() {
    force_no_proxy();
    let mock = FeishuMock::new();
    let base = mock.clone().serve().await;
    mock.put_message("oc_chat1", user_message("om_1", "oc_chat1", "hello"));
    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");

    // One poll tick (token POST + history GET)…
    let mut stream = channel.subscribe();
    let event = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("event within 5s")
        .expect("stream open");
    assert_eq!(event.event_id, "om_1");

    // …and one send (token already cached: send POST only).
    channel
        .send(ChannelDelivery {
            delivery_key: None,
            attachment: None,
            channel: "lark".into(),
            target: json!({"chat_id": "oc_chat1"}),
            content: json!({"text": "done"}),
        })
        .await
        .expect("send accepted");

    let user_agents = mock.user_agents();
    assert!(
        user_agents.len() >= 3,
        "token + history + send requests were captured, got {user_agents:?}"
    );
    for (index, ua) in user_agents.iter().enumerate() {
        assert!(
            ua.starts_with("kian-ext/") && ua.ends_with(" (+issue-watch)"),
            "request #{index} carries the extension User-Agent, got {ua:?}"
        );
    }
}

#[tokio::test]
async fn send_resolves_only_after_the_api_accepts() {
    force_no_proxy();
    let mock = FeishuMock::new();
    let base = mock.clone().serve().await;
    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");

    // chat_id target → receive_id_type=chat_id; content passes through
    // as the policy-shaped text content object.
    let receipt = channel
        .send(ChannelDelivery {
            delivery_key: None,
            attachment: None,
            channel: "lark".into(),
            target: json!({"chat_id": "oc_chat1"}),
            content: json!({"text": "done in 3 words"}),
        })
        .await
        .expect("send accepted");
    assert_eq!(receipt.message_id, "om_sent_1");
    assert!(receipt.ts_ms > 0);
    let sent = mock.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "chat_id");
    assert_eq!(sent[0].1["receive_id"], "oc_chat1");
    assert_eq!(sent[0].1["msg_type"], "text");
    assert_eq!(
        sent[0].1["content"].as_str().unwrap(),
        "{\"text\":\"done in 3 words\"}"
    );

    // open_id target derives receive_id_type=open_id.
    let receipt = channel
        .send(ChannelDelivery {
            delivery_key: None,
            attachment: None,
            channel: "lark".into(),
            target: json!({"open_id": "ou_user"}),
            content: json!({"text": "direct"}),
        })
        .await
        .expect("send accepted");
    assert_eq!(receipt.message_id, "om_sent_1");
    assert_eq!(mock.sent.lock().unwrap()[1].0, "open_id");

    // Rejection → an honest error naming the API's code, never a
    // fabricated receipt.
    mock.reject_sends_with(230034, "receive_id is invalid");
    let err = channel
        .send(ChannelDelivery {
            delivery_key: None,
            attachment: None,
            channel: "lark".into(),
            target: json!({"chat_id": "oc_wrong"}),
            content: json!({"text": "x"}),
        })
        .await
        .expect_err("rejection must error");
    assert!(
        err.to_string().contains("230034"),
        "the honest error names the API code: {err}"
    );

    // Degenerate targets/contents are honest errors before any wire
    // traffic.
    for bad in [
        json!("oc_chat1"),
        json!({}),
        json!({"chat_id": ""}),
        json!({"unknown": "x"}),
    ] {
        let err = channel
            .send(ChannelDelivery {
                delivery_key: None,
                attachment: None,
                channel: "lark".into(),
                target: bad.clone(),
                content: json!({"text": "x"}),
            })
            .await
            .expect_err("bad target must error");
        assert!(matches!(
            err,
            kian_abi::seams::ChannelError::DeliveryFailed(_)
        ));
    }
    let err = channel
        .send(ChannelDelivery {
            delivery_key: None,
            attachment: None,
            channel: "lark".into(),
            target: json!({"chat_id": "oc_chat1"}),
            content: json!("not an object"),
        })
        .await
        .expect_err("non-object content must error");
    assert!(matches!(
        err,
        kian_abi::seams::ChannelError::DeliveryFailed(_)
    ));
    // No wire traffic was spent on the degenerate shapes.
    assert_eq!(mock.sent.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_json_encoded_string_target_is_accepted() {
    force_no_proxy();
    let mock = FeishuMock::new();
    let base = mock.clone().serve().await;
    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");

    // Tool-argument dialects differ: a JSON-encoded string carrying one
    // receive id is the same channel-defined target as the object form.
    let receipt = channel
        .send(ChannelDelivery {
            delivery_key: None,
            attachment: None,
            channel: "lark".into(),
            target: json!("{\"chat_id\": \"oc_chat1\"}"),
            content: json!({"text": "stringified target"}),
        })
        .await
        .expect("a JSON-encoded target object is accepted");
    assert_eq!(receipt.message_id, "om_sent_1");

    let receipt = channel
        .send(ChannelDelivery {
            delivery_key: None,
            attachment: None,
            channel: "lark".into(),
            target: json!("{\"open_id\": \"ou_user\"}"),
            content: json!({"text": "stringified open id"}),
        })
        .await
        .expect("a JSON-encoded open_id target is accepted");
    assert_eq!(receipt.message_id, "om_sent_1");

    let sent = mock.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].0, "chat_id");
    assert_eq!(sent[0].1["receive_id"], "oc_chat1");
    assert_eq!(sent[1].0, "open_id");
    assert_eq!(sent[1].1["receive_id"], "ou_user");
}

#[tokio::test]
async fn a_keyed_delivery_is_refused_before_any_lark_request() {
    let mock = FeishuMock::new();
    let base = mock.clone().serve().await;
    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");
    assert!(!channel.supports_delivery_idempotency());

    let error = channel
        .send(ChannelDelivery {
            delivery_key: Some("job:deliver:run-1:notify".into()),
            attachment: None,
            channel: "lark".into(),
            target: json!({"chat_id": "oc_chat1"}),
            content: json!({"text": "must not send"}),
        })
        .await
        .expect_err("keyed lark delivery is unsupported");

    assert!(
        matches!(error, kian_abi::seams::ChannelError::DeliveryFailed(ref reason)
            if reason.contains("does not support delivery idempotency"))
    );
    assert!(mock.user_agents().is_empty());
    assert!(mock.sent.lock().unwrap().is_empty());
}
// ---------------------------------------------------------------------------
// Live smoke — env-gated, CI-excluded, recorded in README.md.
// ---------------------------------------------------------------------------

/// One manual pass against the real Feishu open APIs. Skips (does not
/// fail) without credentials:
///
/// ```text
/// KIAN_LARK_APP_ID=cli_xxx KIAN_LARK_APP_SECRET=xxx \
/// KIAN_LARK_CHAT_ID=oc_xxx [KIAN_LARK_POLL_CHAT=oc_xxx:topic] \
/// cargo test -p kian-ext-lark --test lark_channel -- --ignored --nocapture
/// ```
#[tokio::test]
#[ignore = "env-gated: set KIAN_LARK_APP_ID / KIAN_LARK_APP_SECRET (and KIAN_LARK_CHAT_ID) and run with --ignored"]
async fn lark_live_smoke_env_gated() {
    let (Ok(app_id), Ok(app_secret)) = (
        std::env::var("KIAN_LARK_APP_ID"),
        std::env::var("KIAN_LARK_APP_SECRET"),
    ) else {
        eprintln!(
            "skipping: KIAN_LARK_APP_ID / KIAN_LARK_APP_SECRET not set (manual, recorded run)"
        );
        return;
    };
    let chat_id = std::env::var("KIAN_LARK_CHAT_ID").ok();
    let poll_chat = std::env::var("KIAN_LARK_POLL_CHAT").ok();

    let mut topics = BTreeMap::new();
    if let Some(spec) = poll_chat.as_ref() {
        // "oc_xxx:topic" — live receive is opt-in per chat.
        let (chat, topic) = spec
            .split_once(':')
            .expect("KIAN_LARK_POLL_CHAT=oc_x:topic");
        topics.insert(chat.to_string(), topic.to_string());
    }
    let channel = LarkChannel::new(
        "lark",
        LarkConfig {
            app_id,
            app_secret,
            api_base: DEFAULT_API_BASE.into(),
            topics,
            poll_interval: Duration::from_secs(2),
        },
    )
    .expect("live config validates");

    if let Some(chat) = chat_id.as_deref() {
        let receipt = channel
            .send(ChannelDelivery {
                delivery_key: None,
                attachment: None,
                channel: "lark".into(),
                target: json!({"chat_id": chat}),
                content: json!({"text": "kian lark live smoke"}),
            })
            .await
            .expect("live send accepted");
        eprintln!("live send ok: message_id={}", receipt.message_id);
    } else {
        eprintln!("live send skipped: KIAN_LARK_CHAT_ID not set");
    }

    if poll_chat.is_some() {
        let mut stream = channel.subscribe();
        let event = tokio::time::timeout(Duration::from_secs(30), stream.next())
            .await
            .expect("a live event within 30s")
            .expect("stream open");
        eprintln!(
            "live receive ok: event_id={} topic={:?} group={:?}",
            event.event_id, event.topic, event.group
        );
    } else {
        eprintln!("live receive skipped: KIAN_LARK_POLL_CHAT not set");
    }
}
