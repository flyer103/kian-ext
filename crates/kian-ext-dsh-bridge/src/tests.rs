//! L1 ABI tests: every route through the real router with tokio plus
//! tower oneshot, and the real SQLite store in a temp directory.
//!
//! The tests cover the section 12 acceptance list: auth, body cap, text and
//! conversation validation, long-poll wake, the exclusive cursor, has_more,
//! restart-safe out dedupe, the panel timeline, retention gaps and generation
//! rotation.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::abi;
use crate::config::{BridgeConfig, Retention};
use crate::routes::{App, UpdatesQuery};

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

struct TestBridge {
    config: BridgeConfig,
}

impl TestBridge {
    fn new() -> Self {
        let dir = temp_dir();
        let config = BridgeConfig {
            listen: "127.0.0.1:0".parse().expect("loopback"),
            token: TOKEN.to_string(),
            state_dir: dir.join("state"),
            conversations: vec!["main".to_string()],
            max_text_bytes: 65_536,
            retention: Retention::default(),
        };
        Self { config }
    }

    fn app(&self) -> Arc<App> {
        App::open(self.config.clone()).expect("bridge app")
    }
}

fn temp_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("kian-dsh-bridge-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn auth_header() -> String {
    format!("Bearer {TOKEN}")
}

fn request(
    method: Method,
    uri: &str,
    authorization: Option<String>,
    payload: Vec<u8>,
) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(value) = authorization {
        builder = builder.header(AUTHORIZATION, value);
    }
    builder = builder.header(CONTENT_TYPE, "application/json");
    builder.body(Body::from(payload)).expect("request")
}

fn get(uri: &str) -> Request<Body> {
    request(Method::GET, uri, Some(auth_header()), Vec::new())
}

fn get_as(uri: &str, authorization: Option<&str>) -> Request<Body> {
    request(
        Method::GET,
        uri,
        authorization.map(ToString::to_string),
        Vec::new(),
    )
}

fn post_json(uri: &str, value: &Value) -> Request<Body> {
    request(
        Method::POST,
        uri,
        Some(auth_header()),
        serde_json::to_vec(value).expect("json"),
    )
}

fn post_raw(uri: &str, payload: Vec<u8>) -> Request<Body> {
    request(Method::POST, uri, Some(auth_header()), payload)
}

async fn send_request(router: &Router, request: Request<Body>) -> Response {
    router.clone().oneshot(request).await.expect("router")
}

async fn response_body(response: Response) -> Value {
    let bytes = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .expect("body");
    serde_json::from_slice(&bytes).expect("json body")
}

async fn call(router: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = send_request(router, request).await;
    let status = response.status();
    (status, response_body(response).await)
}

fn assert_error(value: &Value, kind: &str) {
    assert_eq!(value["protocol"], json!(abi::PROTOCOL));
    assert_eq!(value["ok"], json!(false));
    assert_eq!(value["kind"], json!(kind));
    assert_eq!(value["retry_safe"], json!(true));
    assert!(value["detail"].is_string());
}

fn keys(value: &Value) -> Vec<String> {
    let mut keys: Vec<String> = value.as_object().expect("object").keys().cloned().collect();
    keys.sort();
    keys
}

fn send_ok_body(client_id: &str, text: &str) -> Value {
    json!({"protocol": 1, "client_id": client_id, "conversation": "main", "text": text})
}

fn panel_send_body(text: &str) -> Value {
    json!({"protocol": 1, "conversation": "main", "text": text})
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[tokio::test]
async fn health_reports_the_contract_shape() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let (status, value) = call(&router, get("/v1/health")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["protocol"], json!(abi::PROTOCOL));
    assert_eq!(value["bridge_version"], json!(abi::BRIDGE_VERSION));
    assert!(
        value["instance_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    assert_eq!(value["database"]["ready"], json!(true));
    assert_eq!(
        value["database"]["generation"],
        json!(app.store.generation())
    );
    assert_eq!(value["conversations"], json!(["main"]));
    assert_eq!(value["retention"]["in_days"], json!(7));
    assert_eq!(value["retention"]["out_days"], json!(30));
    assert_eq!(value["retention"]["max_rows_per_direction"], json!(5_000));
    assert_eq!(value["queue"]["in_pending"], json!(0));
    assert_eq!(value["queue"]["out_pending"], json!(0));
    assert_eq!(value["queue"]["oldest_in_missing_since_ms"], Value::Null);
    assert_eq!(value["counters"]["in_total"], json!(0));
    assert_eq!(value["counters"]["out_total"], json!(0));
    assert_eq!(value["counters"]["deduplicated"], json!(0));
    assert_eq!(value["counters"]["gap_answers"], json!(0));
    let path = value["database"]["path"].as_str().expect("path");
    assert!(path.ends_with("bridge.db"));

    let generation_file = bridge.config.state_dir.join("generation");
    let recorded = std::fs::read_to_string(generation_file).expect("generation file");
    assert_eq!(recorded.trim(), app.store.generation());
}

#[tokio::test]
async fn every_route_refuses_missing_and_wrong_tokens() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let routes = [
        (Method::GET, "/v1/health"),
        (Method::GET, "/v1/updates"),
        (Method::GET, "/v1/panel/updates"),
        (Method::POST, "/v1/send"),
        (Method::POST, "/v1/panel/send"),
    ];
    for (method, uri) in routes {
        let (status, value) = call(&router, request(method.clone(), uri, None, Vec::new())).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}");
        assert_error(&value, "unauthorized");

        let wrong = "Bearer not-the-token-not-the-token-not-the-token".to_string();
        let (status, value) = call(&router, request(method, uri, Some(wrong), Vec::new())).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}");
        assert_error(&value, "unauthorized");
    }
}

#[tokio::test]
async fn panel_send_is_served_by_updates_with_its_event_id() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let (status, value) = call(
        &router,
        post_json("/v1/panel/send", &panel_send_body("hello")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["protocol"], json!(abi::PROTOCOL));
    assert_eq!(value["ok"], json!(true));
    assert_eq!(value["seq"], json!(1));
    assert_eq!(value["deduplicated"], json!(false));
    let event_id = value["event_id"].as_str().expect("event id").to_string();
    assert!(value["created_at_ms"].as_i64().is_some());

    let (status, value) = call(&router, get("/v1/updates?since_seq=0")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["protocol"], json!(abi::PROTOCOL));
    assert_eq!(value["next_seq"], json!(1));
    assert_eq!(value["has_more"], json!(false));
    assert_eq!(value["gap"], json!(false));
    let messages = value["messages"].as_array().expect("messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["seq"], json!(1));
    assert_eq!(messages[0]["event_id"], json!(event_id));
    assert_eq!(messages[0]["conversation"], json!("main"));
    assert_eq!(messages[0]["text"], json!("hello"));
    assert!(messages[0]["created_at_ms"].as_i64().is_some());
}

#[tokio::test]
async fn updates_cursor_is_exclusive() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();
    let now = now_ms();
    app.store
        .insert_in("main", "one", None, now)
        .expect("first");
    app.store
        .insert_in("main", "two", None, now)
        .expect("second");

    let (status, value) = call(&router, get("/v1/updates?since_seq=1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["next_seq"], json!(2));
    assert_eq!(value["gap"], json!(false));
    let messages = value["messages"].as_array().expect("messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["seq"], json!(2));
    assert_eq!(messages[0]["text"], json!("two"));

    let (_, value) = call(&router, get("/v1/updates?since_seq=2")).await;
    assert_eq!(value["messages"].as_array().map(Vec::len), Some(0));
    assert_eq!(value["next_seq"], json!(2));
}

#[tokio::test]
async fn panel_updates_returns_both_directions_in_seq_order() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let _ = call(
        &router,
        post_json("/v1/send", &send_ok_body("client-1", "out one")),
    )
    .await;
    let _ = call(
        &router,
        post_json("/v1/panel/send", &panel_send_body("in two")),
    )
    .await;
    let _ = call(
        &router,
        post_json("/v1/send", &send_ok_body("client-2", "out three")),
    )
    .await;

    let (status, value) = call(&router, get("/v1/panel/updates?since_seq=0")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["protocol"], json!(abi::PROTOCOL));
    assert_eq!(value["next_seq"], json!(3));
    assert_eq!(value["gap"], json!(false));
    let rows = value["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["seq"], json!(1));
    assert_eq!(rows[0]["direction"], json!("out"));
    assert_eq!(rows[0]["client_id"], json!("client-1"));
    assert_eq!(rows[0]["message_id"], json!("dsh/client-1"));
    assert!(rows[0].get("event_id").is_none());
    assert_eq!(rows[1]["seq"], json!(2));
    assert_eq!(rows[1]["direction"], json!("in"));
    assert!(rows[1]["event_id"].as_str().is_some());
    assert!(rows[1].get("message_id").is_none());
    assert_eq!(rows[2]["seq"], json!(3));
    assert_eq!(rows[2]["direction"], json!("out"));
}

#[tokio::test]
async fn send_dedupes_by_client_id() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let (status, first) = call(
        &router,
        post_json("/v1/send", &send_ok_body("dedupe-1", "hello")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["deduplicated"], json!(false));
    assert_eq!(first["message_id"], json!("dsh/dedupe-1"));

    let (status, second) = call(
        &router,
        post_json("/v1/send", &send_ok_body("dedupe-1", "hello")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second["deduplicated"], json!(true));
    assert_eq!(second["seq"], first["seq"]);
    assert_eq!(second["message_id"], first["message_id"]);
    assert_eq!(second["created_at_ms"], first["created_at_ms"]);

    let (_, panelled) = call(&router, get("/v1/panel/updates?since_seq=0")).await;
    assert_eq!(panelled["rows"].as_array().map(Vec::len), Some(1));
    let (_, health) = call(&router, get("/v1/health")).await;
    assert_eq!(health["counters"]["out_total"], json!(1));
    assert_eq!(health["counters"]["deduplicated"], json!(1));
}

#[tokio::test]
async fn send_dedupe_survives_restart() {
    let bridge = TestBridge::new();
    let (first_seq, first_message_id) = {
        let app = bridge.app();
        let router = app.router();
        let (_, value) = call(
            &router,
            post_json("/v1/send", &send_ok_body("restart-1", "persisted")),
        )
        .await;
        (value["seq"].clone(), value["message_id"].clone())
    };

    let app = bridge.app();
    let router = app.router();
    let (status, value) = call(
        &router,
        post_json("/v1/send", &send_ok_body("restart-1", "persisted")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["deduplicated"], json!(true));
    assert_eq!(value["seq"], first_seq);
    assert_eq!(value["message_id"], first_message_id);

    let (_, panelled) = call(&router, get("/v1/panel/updates?since_seq=0")).await;
    assert_eq!(panelled["rows"].as_array().map(Vec::len), Some(1));
    let (_, health) = call(&router, get("/v1/health")).await;
    assert_eq!(health["counters"]["out_total"], json!(1));
}

#[tokio::test]
async fn panel_send_dedupes_optional_client_id_and_distinct_without_one() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let with_id =
        json!({"protocol": 1, "client_id": "panel-1", "conversation": "main", "text": "a"});
    let (_, first) = call(&router, post_json("/v1/panel/send", &with_id)).await;
    let (_, second) = call(&router, post_json("/v1/panel/send", &with_id)).await;
    assert_eq!(second["deduplicated"], json!(true));
    assert_eq!(second["seq"], first["seq"]);
    assert_eq!(second["event_id"], first["event_id"]);

    let (_, third) = call(&router, post_json("/v1/panel/send", &panel_send_body("b"))).await;
    let (_, fourth) = call(&router, post_json("/v1/panel/send", &panel_send_body("b"))).await;
    assert_eq!(third["deduplicated"], json!(false));
    assert_eq!(fourth["deduplicated"], json!(false));
    assert_ne!(third["seq"], fourth["seq"]);
    assert_ne!(third["event_id"], fourth["event_id"]);
}

#[tokio::test]
async fn updates_long_polls_then_wakes_on_insert() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let poll_router = router.clone();
    let poll = tokio::spawn(async move {
        let started = Instant::now();
        let (status, value) = call(&poll_router, get("/v1/updates?since_seq=0&wait_ms=5000")).await;
        (started.elapsed(), status, value)
    });

    tokio::time::sleep(Duration::from_millis(150)).await;
    let (status, _) = call(
        &router,
        post_json("/v1/panel/send", &panel_send_body("wake")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (elapsed, status, value) = tokio::time::timeout(Duration::from_secs(5), poll)
        .await
        .expect("long-poll returned")
        .expect("poll task");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["messages"].as_array().map(Vec::len), Some(1));
    assert!(elapsed < Duration::from_secs(4));
}

#[tokio::test]
async fn updates_long_poll_times_out_at_wait_ms() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let started = Instant::now();
    let (status, value) = call(&router, get("/v1/updates?since_seq=0&wait_ms=200")).await;
    let elapsed = started.elapsed();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["messages"].as_array().map(Vec::len), Some(0));
    assert!(elapsed >= Duration::from_millis(150));
    assert!(elapsed < Duration::from_secs(3));
}

#[tokio::test]
async fn a_full_ingest_queue_answers_bridge_busy() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let mut permits = Vec::new();
    while let Ok(permit) = app.ingest.try_acquire() {
        permits.push(permit);
    }
    assert_eq!(permits.len(), 256);

    let (status, value) = call(
        &router,
        post_json("/v1/send", &send_ok_body("busy-1", "hi")),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_error(&value, "bridge_busy");

    drop(permits);
    let (status, value) = call(
        &router,
        post_json("/v1/send", &send_ok_body("busy-1", "hi")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["ok"], json!(true));
}

#[tokio::test]
async fn updates_wait_zero_returns_immediately() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let started = Instant::now();
    let (status, value) = call(&router, get("/v1/updates?since_seq=0&wait_ms=0")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(value["messages"].as_array().map(Vec::len), Some(0));
    assert_eq!(value["next_seq"], json!(0));
    assert_eq!(value["has_more"], json!(false));
    assert_eq!(value["gap"], json!(false));
}

#[tokio::test]
async fn updates_cursor_ahead_answers_gap() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let (status, value) = call(&router, get("/v1/updates?since_seq=99&wait_ms=0")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["gap"], json!(true));
    assert_eq!(value["messages"].as_array().map(Vec::len), Some(0));
    assert_eq!(value["next_seq"], json!(0));

    let (_, health) = call(&router, get("/v1/health")).await;
    assert_eq!(health["counters"]["gap_answers"], json!(1));
}

#[tokio::test]
async fn retention_pruning_answers_gap() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();
    let now = now_ms();
    app.store
        .insert_in("main", "old one", None, 1)
        .expect("old one");
    app.store
        .insert_in("main", "old two", None, 1)
        .expect("old two");
    app.store
        .insert_in("main", "fresh", None, now)
        .expect("fresh");
    app.store.prune(now).expect("prune");

    let (status, value) = call(&router, get("/v1/updates?since_seq=1&wait_ms=0")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["gap"], json!(true));
    assert_eq!(value["next_seq"], json!(3));
    let messages = value["messages"].as_array().expect("messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["seq"], json!(3));
    assert_eq!(messages[0]["text"], json!("fresh"));
}

#[tokio::test]
async fn tail_replay_returns_the_last_200_in_rows() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();
    let now = now_ms();
    for index in 0..205 {
        app.store
            .insert_in("main", &format!("m{index}"), None, now)
            .expect("insert");
    }

    let (status, value) = call(&router, get("/v1/updates?limit=500&since_seq=0")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["gap"], json!(false));
    let messages = value["messages"].as_array().expect("messages");
    assert_eq!(messages.len(), 200);
    assert_eq!(messages[0]["seq"], json!(6));
    assert_eq!(messages[199]["seq"], json!(205));
    assert_eq!(value["next_seq"], json!(205));
}

#[tokio::test]
async fn panel_tail_replay_covers_both_directions() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();
    let now = now_ms();
    for index in 0..100 {
        app.store
            .insert_in("main", &format!("in{index}"), None, now)
            .expect("in");
        app.store
            .insert_out(
                &format!("client-{index}"),
                "main",
                &format!("out{index}"),
                now,
            )
            .expect("out");
    }

    let (status, value) = call(&router, get("/v1/panel/updates?limit=500&since_seq=0")).await;
    assert_eq!(status, StatusCode::OK);
    let rows = value["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 200);
    assert_eq!(rows[0]["seq"], json!(1));
    assert_eq!(rows[199]["seq"], json!(200));
    assert_eq!(value["next_seq"], json!(200));
}

#[tokio::test]
async fn page_parameters_are_validated() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    for uri in [
        "/v1/updates?limit=0",
        "/v1/updates?limit=501",
        "/v1/updates?limit=abc",
        "/v1/updates?since_seq=abc",
        "/v1/panel/updates?wait_ms=abc",
    ] {
        let (status, value) = call(&router, get(uri)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_error(&value, "bad_request");
    }
}

#[tokio::test]
async fn send_rejects_bad_requests() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();
    let long_client_id = "c".repeat(129);
    let huge_text = "x".repeat(65_537);
    let cases = [
        json!({"protocol": 1, "client_id": "c1", "conversation": "main", "text": ""}),
        json!({"protocol": 1, "client_id": "c1", "conversation": "main", "text": "   "}),
        json!({"protocol": 1, "client_id": "c1", "conversation": "main", "text": huge_text}),
        json!({"protocol": 1, "client_id": "c1", "conversation": "other", "text": "hi"}),
        json!({"protocol": 1, "conversation": "main", "text": "hi"}),
        json!({"protocol": 1, "client_id": "", "conversation": "main", "text": "hi"}),
        json!({"protocol": 1, "client_id": long_client_id, "conversation": "main", "text": "hi"}),
        json!({"protocol": 2, "client_id": "c1", "conversation": "main", "text": "hi"}),
    ];
    for payload in cases {
        let (status, value) = call(&router, post_json("/v1/send", &payload)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{payload}");
        assert_error(&value, "bad_request");
    }

    let (status, value) = call(
        &router,
        post_json(
            "/v1/panel/send",
            &json!({"conversation": "other", "text": "hi"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_error(&value, "bad_request");

    let boundary = "x".repeat(65_536);
    let (status, value) = call(
        &router,
        post_json("/v1/send", &send_ok_body("boundary", &boundary)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["ok"], json!(true));
}

#[tokio::test]
async fn bodies_and_json_are_validated() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let (status, value) = call(&router, post_raw("/v1/send", vec![b'x'; 1_100_000])).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_error(&value, "too_large");

    for payload in [b"{".to_vec(), b"[]".to_vec(), b"null".to_vec()] {
        let (status, value) = call(&router, post_raw("/v1/send", payload)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_error(&value, "bad_request");
    }
}

#[tokio::test]
async fn health_queue_counts_advance_with_cursors() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let _ = call(
        &router,
        post_json("/v1/panel/send", &panel_send_body("one")),
    )
    .await;
    let _ = call(
        &router,
        post_json("/v1/panel/send", &panel_send_body("two")),
    )
    .await;
    let (_, health) = call(&router, get("/v1/health")).await;
    assert_eq!(health["queue"]["in_pending"], json!(2));
    assert!(
        health["queue"]["oldest_in_missing_since_ms"]
            .as_i64()
            .is_some()
    );

    let _ = call(&router, get("/v1/updates?since_seq=0")).await;
    let (_, health) = call(&router, get("/v1/health")).await;
    assert_eq!(health["queue"]["in_pending"], json!(0));
    assert_eq!(health["queue"]["oldest_in_missing_since_ms"], Value::Null);

    let _ = call(
        &router,
        post_json("/v1/send", &send_ok_body("queue-1", "out")),
    )
    .await;
    let (_, health) = call(&router, get("/v1/health")).await;
    assert_eq!(health["queue"]["out_pending"], json!(1));

    let _ = call(&router, get("/v1/panel/updates?since_seq=0")).await;
    let (_, health) = call(&router, get("/v1/health")).await;
    assert_eq!(health["queue"]["out_pending"], json!(0));
}

#[tokio::test]
async fn replacing_the_database_rotates_the_generation_and_answers_gap() {
    let bridge = TestBridge::new();
    let first_generation = {
        let app = bridge.app();
        let router = app.router();
        let _ = call(
            &router,
            post_json("/v1/send", &send_ok_body("gen-1", "before")),
        )
        .await;
        app.store.generation().to_string()
    };

    for name in ["bridge.db", "bridge.db-wal", "bridge.db-shm"] {
        let _ = std::fs::remove_file(bridge.config.state_dir.join(name));
    }

    let app = bridge.app();
    let router = app.router();
    let second_generation = app.store.generation().to_string();
    assert_ne!(first_generation, second_generation);

    let (status, value) = call(&router, get("/v1/updates?since_seq=1&wait_ms=0")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["gap"], json!(true));
    assert_eq!(value["next_seq"], json!(0));
    assert_eq!(value["generation"], json!(second_generation));
}

#[tokio::test]
async fn unknown_routes_still_answer_json() {
    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();

    let (status, value) = call(&router, get("/v1/nope")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(value["protocol"], json!(abi::PROTOCOL));
    assert_eq!(value["ok"], json!(false));
    assert_eq!(value["kind"], json!("bad_request"));
}

#[tokio::test]
async fn fixtures_describe_the_live_shapes() {
    for name in abi::FIXTURE_NAMES {
        let fixture = abi::fixture(name).unwrap_or_else(|| panic!("missing fixture {name}"));
        assert!(fixture.is_object(), "{name}");
    }

    let query: UpdatesQuery =
        serde_json::from_value(abi::fixture("updates.query.json").expect("query")).expect("query");
    assert_eq!(query.since_seq, 120);
    assert_eq!(query.limit, 200);
    assert_eq!(query.wait_ms, 5_000);
    let panel_query: UpdatesQuery =
        serde_json::from_value(abi::fixture("panel-updates.query.json").expect("query"))
            .expect("panel query");
    assert_eq!(panel_query.since_seq, 121);
    assert_eq!(panel_query.limit, 200);

    let bridge = TestBridge::new();
    let app = bridge.app();
    let router = app.router();
    let now = now_ms();
    app.store.insert_in("main", "in", None, now).expect("in");
    app.store
        .insert_out("client-1", "main", "out", now)
        .expect("out");

    let (_, health) = call(&router, get("/v1/health")).await;
    let expected = abi::fixture("health.response.json").expect("health fixture");
    assert_eq!(keys(&health), keys(&expected));
    assert_eq!(keys(&health["database"]), keys(&expected["database"]));
    assert_eq!(keys(&health["retention"]), keys(&expected["retention"]));
    assert_eq!(keys(&health["queue"]), keys(&expected["queue"]));
    assert_eq!(keys(&health["counters"]), keys(&expected["counters"]));

    let (_, updates) = call(&router, get("/v1/updates?since_seq=0")).await;
    let expected = abi::fixture("updates.response.json").expect("updates fixture");
    assert_eq!(keys(&updates), keys(&expected));
    assert_eq!(
        keys(&updates["messages"][0]),
        keys(&expected["messages"][0])
    );

    let (_, panel) = call(&router, get("/v1/panel/updates?since_seq=0")).await;
    let expected = abi::fixture("panel-updates.response.json").expect("panel fixture");
    assert_eq!(keys(&panel), keys(&expected));
    assert_eq!(keys(&panel["rows"][0]), keys(&expected["rows"][0]));
    assert_eq!(keys(&panel["rows"][1]), keys(&expected["rows"][1]));

    let (_, sent) = call(
        &router,
        post_json("/v1/send", &send_ok_body("fixture-1", "hi")),
    )
    .await;
    let expected = abi::fixture("send.response.json").expect("send fixture");
    assert_eq!(keys(&sent), keys(&expected));

    let (_, panelled) = call(&router, post_json("/v1/panel/send", &panel_send_body("hi"))).await;
    let expected = abi::fixture("panel-send.response.json").expect("panel send fixture");
    assert_eq!(keys(&panelled), keys(&expected));

    let (_, error) = call(&router, get_as("/v1/health", None)).await;
    let expected = abi::fixture("error.response.json").expect("error fixture");
    assert_eq!(keys(&error), keys(&expected));
    assert_eq!(error["kind"], json!("unauthorized"));
}
