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
use kian_abi::seams::{ChannelAdapter, ChannelDelivery, ChannelEvent};
use kian_ext_lark::{DEFAULT_API_BASE, LarkChannel, LarkConfig, SUBSCRIBER_CAPACITY};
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
    // integer here so tests can read the walk). Only the page is
    // copied out under the lock, so a 32-page walk stays fast on a
    // chat with thousands of messages.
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
    let ascending = query.get("sort_type").map(String::as_str) == Some("ByCreateTimeAsc");
    let (items, has_more) = {
        let chats = state.chats.lock().unwrap();
        let history: &[Value] = chats.get(&chat_id).map(Vec::as_slice).unwrap_or(&[]);
        let items: Vec<Value> = if ascending {
            history
                .iter()
                .skip(offset)
                .take(page_size)
                .cloned()
                .collect()
        } else {
            // Newest first: count back from the end of the chronology.
            let end = history.len().saturating_sub(offset);
            let start = end.saturating_sub(page_size);
            history[start..end].iter().rev().cloned().collect()
        };
        let has_more = offset + items.len() < history.len();
        (items, has_more)
    };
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
    lark_config_polling(base, topics, Duration::from_millis(20))
}

/// A lark config whose receive loop ticks every `interval`.
fn lark_config_polling(base: &str, topics: &[(&str, &str)], interval: Duration) -> LarkConfig {
    LarkConfig {
        app_id: "cli_mock".into(),
        app_secret: "mock-secret".into(),
        api_base: base.to_string(),
        topics: topics
            .iter()
            .map(|(c, t)| ((*c).to_string(), (*t).to_string()))
            .collect(),
        poll_interval: interval,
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
    stream: &mut futures::stream::BoxStream<'static, ChannelEvent>,
    quiet: Duration,
) -> Vec<String> {
    let mut ids = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(quiet, stream.next()).await {
        ids.push(event.event_id);
    }
    ids
}

/// Reads exactly `n` events (5s each), returning the event ids in
/// arrival order.
async fn read_n(
    stream: &mut futures::stream::BoxStream<'static, ChannelEvent>,
    n: usize,
) -> Vec<String> {
    let mut ids = Vec::with_capacity(n);
    for _ in 0..n {
        let event = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("an event within 5s")
            .expect("stream open");
        ids.push(event.event_id);
    }
    ids
}

/// The next event, within 5s.
async fn next_event(
    stream: &mut futures::stream::BoxStream<'static, ChannelEvent>,
) -> ChannelEvent {
    tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("an event within 5s")
        .expect("stream open")
}

/// Splits history GETs into ticks: a tick starts at every newest-page
/// request (no page token) and runs until the next one. A leading
/// partial tick (the slice began mid-walk) is dropped; the last tick is
/// partial only if the slice ended mid-walk.
fn ticks(queries: &[HistoryQuery]) -> Vec<Vec<HistoryQuery>> {
    let starts: Vec<usize> = queries
        .iter()
        .enumerate()
        .filter(|(_, query)| query.page_token.is_none())
        .map(|(index, _)| index)
        .collect();
    starts
        .iter()
        .enumerate()
        .map(|(n, &start)| {
            let end = starts.get(n + 1).copied().unwrap_or(queries.len());
            queries[start..end].to_vec()
        })
        .collect()
}

/// `requests` history GETs: one newest-page request, then the
/// continuation pages at the mock's offsets (50 apart) — the shape of a
/// tick that read that many pages.
fn assert_walk(tick: &[HistoryQuery], requests: usize) {
    assert_eq!(tick.len(), requests, "a {requests}-page walk: {tick:?}");
    for (page, query) in tick.iter().enumerate() {
        assert_eq!(query.sort_type.as_deref(), Some("ByCreateTimeDesc"));
        assert_eq!(query.page_size.as_deref(), Some("50"));
        assert_eq!(
            query.page_token,
            (page > 0).then(|| (page * 50).to_string()),
            "page {page}: {query:?}"
        );
    }
}

fn assert_chronological<T: PartialOrd + std::fmt::Debug>(ids: &[T], what: &str) {
    assert!(
        ids.windows(2).all(|pair| pair[0] < pair[1]),
        "{what}: chronological order, got {} ids from {:?} to {:?}",
        ids.len(),
        ids.first(),
        ids.last()
    );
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
// The history walk: newest page first, stops at the first read page; what
// it reads is delivered `SUBSCRIBER_CAPACITY` per tick.
// ---------------------------------------------------------------------------

/// A chat with more history than one walk can read (33 pages against
/// the 32-page bound) stays reachable: the walk reads the *newest*
/// window — never the oldest 1600 — and the whole window is delivered
/// in chronological order, newest last, paced at the subscriber queue
/// bound per tick (nothing is marked read before it is delivered).
/// Once the window is delivered, a quiet tick costs exactly one page; a
/// new message costs two (the boundary page plus the read page under
/// it), and then the newest message surfaces.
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

    // The backlog: the entire newest window, om_0051..=om_1650, paced at
    // SUBSCRIBER_CAPACITY per tick and in chronological order.
    let first = next_event(&mut stream).await;
    let mut ids = vec![first.event_id];
    ids.extend(drain_until_quiet(&mut stream, Duration::from_millis(150)).await);
    let expected: Vec<String> = (51..=1650).map(|n| format!("om_{n:04}")).collect();
    assert_eq!(ids, expected, "the whole newest window, chronological");
    assert_eq!(channel.dropped_pending(), 0);

    // The first tick walked exactly the 32 newest pages and never asked
    // for the 33rd; every tick after it (the paced delivery) read one page.
    let walks = ticks(&mock.history_queries());
    assert_walk(&walks[0], 32);
    assert!(
        walks[1..].iter().all(|tick| tick.len() == 1),
        "a tick that only delivers reads one page: {:?}",
        &walks[1..]
    );

    // Steady state: every tick reads the newest page, finds it read,
    // and stops — one request per tick, none past the first page.
    let before = mock.history_queries().len();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let steady = ticks(&mock.history_queries()[before..]);
    assert!(
        steady.len() >= 3,
        "ticks ran while nothing changed: {steady:?}"
    );
    assert!(
        steady.iter().all(|tick| tick.len() == 1),
        "a quiet tick never pages past the newest page: {steady:?}"
    );

    // A new message surfaces, and exactly one tick — the one that found
    // it — read a second page: the boundary page, then the read page.
    let before = mock.history_queries().len();
    mock.put_message("oc_chat1", user_message("om_1651", "oc_chat1", "fresh"));
    let fresh = next_event(&mut stream).await;
    assert_eq!(fresh.event_id, "om_1651");
    let after = ticks(&mock.history_queries()[before..]);
    let boundary: Vec<_> = after.iter().filter(|tick| tick.len() > 1).collect();
    assert_eq!(boundary.len(), 1, "exactly one boundary tick: {after:?}");
    assert_walk(boundary[0], 2);
    assert!(
        after.iter().all(|tick| tick.len() == 1 || tick.len() == 2),
        "no tick read past the read page: {after:?}"
    );
}

/// The newest page holding nothing surfacing (a wall of the app's own
/// replies) does not end the first walk: the user message behind it
/// surfaces. The walk remembers the ids of everything it reads that
/// never surfaces, so from then on that page counts as read — a quiet
/// tick reads it and stops: one page, never more.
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
    let event = next_event(&mut stream).await;
    assert_eq!(event.event_id, "om_user");
    let none = tokio::time::timeout(Duration::from_millis(150), stream.next()).await;
    assert!(none.is_err() || none.unwrap().is_none());

    // The first walk went under the wall: the newest page, then the
    // page with the user message. Every tick since reads one page: the
    // wall's ids are remembered as read.
    let walks = ticks(&mock.history_queries());
    assert_walk(&walks[0], 2);
    assert!(walks.len() >= 4, "ticks ran: {:?}", &walks[1..]);
    assert!(
        walks[1..].iter().all(|tick| tick.len() == 1),
        "a quiet tick reads only the wall page: {:?}",
        &walks[1..]
    );
}

/// The window is a lossy boundary, by design: more new messages than
/// one window between two ticks (1700 against 1600) surface only the
/// newest window — what sits between the previous read and the window
/// (om_0002..=om_0101) is left behind for good, never fetched on a later
/// tick — and the chat stays reachable for what comes after.
#[tokio::test]
async fn a_burst_larger_than_the_window_leaves_its_oldest_part_behind() {
    force_no_proxy();
    let mock = FeishuMock::new();
    mock.put_message(
        "oc_chat1",
        user_message("om_0001", "oc_chat1", "before the burst"),
    );
    let base = mock.clone().serve().await;
    let channel = LarkChannel::new("lark", lark_config(&base, &[("oc_chat1", "ci")]))
        .expect("valid lark config");
    let mut stream = channel.subscribe();
    let first = next_event(&mut stream).await;
    assert_eq!(first.event_id, "om_0001");

    // The burst lands between two ticks.
    let before = mock.history_queries().len();
    for n in 2..=1701 {
        mock.put_message(
            "oc_chat1",
            user_message(&format!("om_{n:04}"), "oc_chat1", "burst"),
        );
    }
    let next = next_event(&mut stream).await;
    let mut ids = vec![next.event_id];
    ids.extend(drain_until_quiet(&mut stream, Duration::from_millis(150)).await);
    let expected: Vec<String> = (102..=1701).map(|n| format!("om_{n:04}")).collect();
    assert_eq!(
        ids, expected,
        "only the newest window surfaces, om_0002..=om_0101 are left behind"
    );

    // One tick read the full 32 pages; every other tick read one — the
    // walk does not go back for what was left behind.
    let after = ticks(&mock.history_queries()[before..]);
    let full: Vec<_> = after.iter().filter(|tick| tick.len() > 1).collect();
    assert_eq!(full.len(), 1, "exactly one full walk: {after:?}");
    assert_walk(full[0], 32);
    assert!(
        after.iter().all(|tick| tick.len() == 1 || tick.len() == 32),
        "no other tick paged: {after:?}"
    );

    // Steady state is one page per tick, and the chat is not deaf.
    let before = mock.history_queries().len();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let steady = ticks(&mock.history_queries()[before..]);
    assert!(steady.len() >= 3, "ticks ran: {steady:?}");
    assert!(
        steady.iter().all(|tick| tick.len() == 1),
        "a quiet tick reads one page: {steady:?}"
    );
    mock.put_message(
        "oc_chat1",
        user_message("om_1702", "oc_chat1", "after the burst"),
    );
    let after_burst = next_event(&mut stream).await;
    assert_eq!(after_burst.event_id, "om_1702");
}

/// The seen ring is per chat: a chat that keeps feeding the loop more
/// than one ring of ids (three full windows) never evicts a quiet chat's
/// newest page — which would read as new again and resurface. Every
/// event arrives exactly once, and the quiet chat's message is not stuck
/// behind the other chat's backlog: delivery is round-robin.
#[tokio::test]
async fn a_busy_chat_does_not_evict_a_quiet_chats_seen_page() {
    force_no_proxy();
    let mock = FeishuMock::new();
    mock.put_message("oc_quiet", user_message("om_quiet", "oc_quiet", "hi"));
    let busy = |from: usize| {
        for n in from..from + 1600 {
            mock.put_message(
                "oc_busy",
                user_message(&format!("om_busy_{n:04}"), "oc_busy", "burst"),
            );
        }
    };
    busy(1);
    let base = mock.clone().serve().await;
    let channel = LarkChannel::new(
        "lark",
        lark_config(&base, &[("oc_busy", "ci"), ("oc_quiet", "ops")]),
    )
    .expect("valid lark config");
    let mut stream = channel.subscribe();

    // Three windows of busy traffic, each delivered before the next lands.
    let mut ids = Vec::new();
    for round in 0..3 {
        if round > 0 {
            busy(1 + round * 1600);
        }
        ids.extend(drain_until_quiet(&mut stream, Duration::from_millis(150)).await);
    }
    assert_eq!(ids.len(), 3 * 1600 + 1, "everything arrived: {}", ids.len());
    let mut unique = ids.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), ids.len(), "no event resurfaced");
    assert_eq!(channel.dropped_pending(), 0);
    assert_eq!(channel.dropped_full(), 0);

    // The quiet chat's one message arrived on the first tick, not after
    // the busy chat's whole first window.
    let quiet_at = ids
        .iter()
        .position(|id| id == "om_quiet")
        .expect("the quiet chat's message arrived");
    assert!(quiet_at < SUBSCRIBER_CAPACITY, "om_quiet at {quiet_at}");
    assert!(
        ids.contains(&"om_busy_4800".to_string()),
        "the newest busy message arrived"
    );
    let busy_ids: Vec<&String> = ids.iter().filter(|id| id.starts_with("om_busy_")).collect();
    assert_chronological(&busy_ids, "the busy chat");
}

/// A chat's undelivered backlog is bounded at one window: when a second
/// full window lands before the first is delivered, the oldest pending
/// events are dropped (counted and audit-logged) and the newest window is
/// what gets delivered. A slower cadence keeps the second window between
/// two ticks.
#[tokio::test]
async fn a_backlog_past_one_window_drops_its_oldest_pending_events() {
    force_no_proxy();
    let mock = FeishuMock::new();
    for n in 1..=1600 {
        mock.put_message(
            "oc_chat1",
            user_message(&format!("om_{n:04}"), "oc_chat1", "first window"),
        );
    }
    let base = mock.clone().serve().await;
    let channel = LarkChannel::new(
        "lark",
        lark_config_polling(&base, &[("oc_chat1", "ci")], Duration::from_millis(100)),
    )
    .expect("valid lark config");
    let mut stream = channel.subscribe();

    // Tick 1 reads the window and delivers its first 256.
    let first = read_n(&mut stream, SUBSCRIBER_CAPACITY).await;
    assert_eq!(first[0], "om_0001");
    assert_eq!(first[255], "om_0256");

    // A second full window lands before tick 2.
    for n in 1601..=3200 {
        mock.put_message(
            "oc_chat1",
            user_message(&format!("om_{n:04}"), "oc_chat1", "second window"),
        );
    }
    // Tick 2 delivers om_0257..=om_0512, then the bound is hit with 2688
    // pending: om_0513..=om_1600 (1088) are dropped. The ticks after
    // deliver the second window whole.
    let rest = drain_until_quiet(&mut stream, Duration::from_millis(250)).await;
    assert_eq!(channel.dropped_pending(), 1088);
    assert_eq!(
        rest.len(),
        SUBSCRIBER_CAPACITY + 1600,
        "delivered: {}",
        rest.len()
    );
    assert_eq!(rest[0], "om_0257");
    assert_eq!(rest[255], "om_0512");
    assert_eq!(rest[256], "om_1601");
    assert_eq!(rest[SUBSCRIBER_CAPACITY + 1600 - 1], "om_3200");
    assert!(
        !rest
            .iter()
            .any(|id| (513..=1600).any(|n| id == &format!("om_{n:04}"))),
        "the dropped events never arrive"
    );
    assert_chronological(&rest[..256], "the rest of the first window");
    assert_chronological(&rest[256..], "the second window");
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
