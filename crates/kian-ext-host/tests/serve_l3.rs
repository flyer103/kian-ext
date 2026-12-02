//! L3: the out-of-tree composition root serves a real turn end to end.
//!
//! A config whose only tool is host-contributed boots [`KianExtHost`], which
//! mounts `web_search` from `extensions.web:`. One scripted turn issues a
//! `web_search` tool call, the host's tool really runs against a local search
//! endpoint (bearer key from the configured env), and the session event stream
//! carries the truthful `tool/call` / `tool/result` pair before the final
//! answer and a `completed` end. Nothing here is mocked above the transport
//! boundary: the kernel, the bundle-free loop, the host contributed tools and
//! the SSE read model are the real ones.
//!
//! Runs with `NO_PROXY=127.0.0.1,localhost` (AGENTS.md gotcha).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::post;
use common::{
    ConfigTuning, ScriptedResponse, force_no_proxy, spawn_scripted_provider, temp_dir,
    write_config_with,
};
use futures::StreamExt;
use kian_abi::wire::{KianClient, SseFrame};
use kian_cli::config::ServeConfig;
use kian_cli::server::Server;
use kian_ext_host::KianExtHost;
use serde_json::json;

const SEARCH_KEY_ENV: &str = "KIAN_E2E_WEB_KEY";
const SEARCH_KEY: &str = "web-test-key";

/// What the local search endpoint observed: the request count, how many
/// carried the configured bearer key, and the last posted body.
#[derive(Default)]
struct SearchProbe {
    requests: AtomicUsize,
    authorized: AtomicUsize,
    last_body: std::sync::Mutex<Option<serde_json::Value>>,
}

async fn search(
    State(probe): State<Arc<SearchProbe>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Json<serde_json::Value> {
    probe.requests.fetch_add(1, Ordering::SeqCst);
    if headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        == Some(&format!("Bearer {SEARCH_KEY}"))
    {
        probe.authorized.fetch_add(1, Ordering::SeqCst);
    }
    if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&body) {
        *probe.last_body.lock().expect("search body lock") = Some(value);
    }
    axum::response::Json(json!({
        "results": [{
            "title": "Durable agents",
            "url": "https://example.test/durable",
            "snippet": "An append-only event stream is the truth."
        }]
    }))
}

async fn spawn_search_endpoint() -> (String, Arc<SearchProbe>) {
    let probe = Arc::new(SearchProbe::default());
    let app = Router::new()
        .route("/v1/tools/search", post(search))
        .with_state(Arc::clone(&probe));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind search endpoint");
    let addr = listener.local_addr().expect("search addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("search serve");
    });
    (format!("http://{addr}"), probe)
}

/// The common config plus one host-owned `extensions.web:` block, so the
/// only web tools in the process are the ones the extension host mounts.
fn write_host_config(
    dir: &std::path::Path,
    provider_base: &str,
    search_base: &str,
) -> std::path::PathBuf {
    let sqlite = dir.join("kian.sqlite");
    let path = write_config_with(
        dir,
        "kian.yaml",
        &sqlite,
        provider_base,
        "127.0.0.1:7345",
        &ConfigTuning {
            tools: vec!["web_search".into()],
            ..ConfigTuning::default()
        },
    );
    let mut yaml = std::fs::read_to_string(&path).expect("read kian.yaml");
    yaml.push_str(&format!(
        "extensions:\n  web:\n    base_url: \"{search_base}\"\n    api_key_env: {SEARCH_KEY_ENV}\n"
    ));
    std::fs::write(&path, yaml).expect("write kian.yaml with extensions");
    path
}

async fn rpc(
    client: &reqwest::Client,
    base: &str,
    method: &str,
    params: serde_json::Value,
) -> serde_json::Value {
    let resp = client
        .post(format!("{base}/rpc"))
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
        .send()
        .await
        .expect("rpc send");
    assert_eq!(resp.status(), 200);
    resp.json().await.expect("rpc json")
}

async fn serve(server: Arc<Server>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let router = server.router();
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve");
    });
    format!("http://{addr}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_web_tool_runs_end_to_end_through_the_kernel() {
    force_no_proxy();
    // The host reads the key at assembly time, fail-closed: set it first.
    unsafe { std::env::set_var(SEARCH_KEY_ENV, SEARCH_KEY) };
    let dir = temp_dir("ext-host-l3");
    let (search_base, probe) = spawn_search_endpoint().await;
    let (provider_base, _mock) = spawn_scripted_provider(
        vec![
            ScriptedResponse::ToolCall {
                id: "call-web-1".into(),
                name: "web_search".into(),
                arguments: json!({"query": "durable execution runtime"}),
            },
            ScriptedResponse::Text("The kernel is durable.".into()),
        ],
        0,
    )
    .await;
    let path = write_host_config(&dir, &provider_base, &search_base);
    let config = ServeConfig::load(&path).expect("config loads");
    let server = Server::from_config_with(config, Arc::new(KianExtHost))
        .await
        .expect("assemble with the extension host");
    let base = serve(Arc::new(server)).await;

    let client = reqwest::Client::new();
    let created = rpc(&client, &base, "create_session", json!({})).await;
    let sid = created["result"]["session"]
        .as_str()
        .expect("session id")
        .to_owned();
    let wire = KianClient::new(&base);
    // Subscribe before the turn: the stream is the assertion surface.
    let mut frames = wire.events(&sid).await.expect("open the event stream");
    rpc(
        &client,
        &base,
        "submit",
        json!({"session": sid, "content": "search for durable execution", "idempotency_key": "l3-web-1"}),
    )
    .await;

    let mut events: Vec<serde_json::Value> = Vec::new();
    let mut ended = false;
    while let Some(item) = tokio::time::timeout(Duration::from_secs(30), frames.next())
        .await
        .expect("event stream timeout")
    {
        match item.expect("sse frame") {
            SseFrame::Kian(event) | SseFrame::KianWithId { data: event, .. } => {
                events.push(event);
            }
            SseFrame::KianFanIn { .. } => {}
            SseFrame::Done => {
                ended = true;
                break;
            }
            SseFrame::Error(message) => panic!("the event stream failed: {message}"),
        }
    }
    assert!(
        ended,
        "the stream never reached done after {} events",
        events.len()
    );

    // The host tool really ran: one search request, bearer-authenticated with
    // the key the kernel's config block named, carrying the model's query.
    assert_eq!(
        probe.requests.load(Ordering::SeqCst),
        1,
        "the host web tool did not reach the search endpoint: {events:?}"
    );
    assert_eq!(
        probe.authorized.load(Ordering::SeqCst),
        1,
        "the search request did not carry the configured bearer key"
    );
    let posted = probe
        .last_body
        .lock()
        .expect("search body lock")
        .clone()
        .expect("the search endpoint saw no body");
    assert_eq!(posted["query"], "durable execution runtime");

    // Log-before-execute: the call is committed, and its result is the tool's
    // real output (the local endpoint's results array), not an error.
    let call = events
        .iter()
        .find(|event| event["kind"] == "tool/call")
        .expect("no tool/call event");
    assert_eq!(call["bytes"]["content"]["name"], "web_search");
    let result = events
        .iter()
        .find(|event| event["kind"] == "tool/result")
        .expect("no tool/result event");
    assert_eq!(result["bytes"]["content"]["is_error"], false);
    assert_eq!(
        result["bytes"]["content"]["output"]["results"][0]["title"],
        "Durable agents"
    );

    // The turn finished with a final answer and the honest terminal state.
    let answer = events
        .iter()
        .rev()
        .find(|event| event["kind"] == "assistant/message")
        .expect("no assistant/message event");
    assert_eq!(answer["bytes"]["content"]["text"], "The kernel is durable.");
    let end = events
        .iter()
        .find(|event| event["kind"] == "session/ended")
        .expect("no session/ended event");
    assert_eq!(end["reason"], "completed");
}
