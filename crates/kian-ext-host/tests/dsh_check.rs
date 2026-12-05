//! L2: the dsh check preflight against an in-process bridge (CHANNEL-DSH section 7.4).

use std::path::{Path, PathBuf};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use kian_ext_host::dsh_check::{DshCheckArgs, run_check_with_token};
use serde_json::{Value, json};

const TOKEN: &str = "test-dsh-token";

#[derive(Clone)]
struct Bridge {
    conversations: Vec<String>,
    database_ready: bool,
    unauthorized: bool,
}

async fn health(State(bridge): State<Bridge>, headers: HeaderMap) -> (StatusCode, Json<Value>) {
    let bearer = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok());
    if bridge.unauthorized || bearer != Some(&format!("Bearer {TOKEN}")) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"protocol": 1, "ok": false, "kind": "unauthorized"})),
        );
    }
    (
        StatusCode::OK,
        Json(json!({
            "protocol": 1,
            "bridge_version": "test-bridge-0.1.0",
            "instance_id": "test-instance",
            "database": {
                "ready": bridge.database_ready,
                "generation": "gen-1",
                "path": "/tmp/test-bridge.sqlite",
            },
            "conversations": bridge.conversations,
            "retention": {"in_days": 7, "out_days": 7, "max_rows_per_direction": 2000},
            "queue": {"in_pending": 0, "out_pending": 0, "oldest_in_missing_since_ms": 0},
            "counters": {"in_total": 0, "out_total": 0, "deduplicated": 0, "gap_answers": 0},
        })),
    )
}

async fn serve(bridge: Bridge) -> String {
    let app = Router::new()
        .route("/v1/health", get(health))
        .with_state(bridge);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a loopback port");
    let addr = listener.local_addr().expect("the bound address");
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve the mock bridge");
    });
    format!("http://{addr}")
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("kian-ext-dsh-check-{tag}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("create the fixture directory");
    dir
}

fn write_config(bridge_url: &str, topics: &[&str], state_dir: &Path) -> PathBuf {
    let topics_yaml = topics
        .iter()
        .map(|topic| format!("          {topic}: dsh"))
        .collect::<Vec<_>>()
        .join("\n");
    let yaml = format!(
        r#"listen: "127.0.0.1:7433"
storage:
  sqlite: ":memory:"
providers:
  p:
    base_url: "http://127.0.0.1:1/v1"
    api_key_env: P_KEY
agent:
  id: a
  model_slots:
    main: {{ provider: p, model: m }}
  tools: [fs_read]
agents:
  router:
    id: router
    version: 1
    model_slots:
      router: {{ provider: p, model: m }}
    tools: [spawn_worker, reply, deliver_structured]
  worker:
    id: worker
    version: 2
    model_slots:
      main: {{ provider: p, model: m }}
    tools: [fs_list]
plugins: ["openai-compat", "local-tools", "superagent"]
superagent:
  router:
    session_id: "69d9e9b0-028c-4720-ae91-1f75fd8d472a"
    agent: router
    slot: router
  worker:
    agent: worker
  channels:
    dsh:
      type: dsh
      dsh:
        bridge_url: "{bridge_url}"
        topics:
{topics_yaml}
        state_dir: "{state_dir}"
recovery:
  rules:
    - class: unknown
      action: fail
"#,
        state_dir = state_dir.display()
    );
    let path = temp_dir("config").join("kian.yaml");
    std::fs::write(&path, yaml).expect("write the config");
    path
}

fn args(config: &Path) -> DshCheckArgs {
    DshCheckArgs {
        config: config.to_path_buf(),
        channel: None,
        json: false,
    }
}

fn bridge(conversations: &[&str], database_ready: bool) -> Bridge {
    Bridge {
        conversations: conversations
            .iter()
            .map(|value| (*value).to_string())
            .collect(),
        database_ready,
        unauthorized: false,
    }
}

#[tokio::test]
async fn a_matching_conversation_set_passes_and_renders_the_report() {
    let url = serve(bridge(&["main"], true)).await;
    let dir = temp_dir("match");
    let config = write_config(&url, &["main"], &dir.join("state"));
    let report = run_check_with_token(&args(&config), Some(TOKEN.to_string()))
        .await
        .expect("the preflight passes");
    assert!(report.contains("DSH channel"), "{report}");
    assert!(report.contains("protocol 1"), "{report}");
    assert!(report.contains("conversations: main"), "{report}");
    assert!(report.contains("topics: main"), "{report}");
    assert!(report.contains("OK"), "{report}");
    assert!(!report.contains(TOKEN), "the report never prints the token");
}

#[tokio::test]
async fn a_configured_topic_the_bridge_does_not_serve_fails() {
    let url = serve(bridge(&["main"], true)).await;
    let dir = temp_dir("topics-only");
    let config = write_config(&url, &["main", "side"], &dir.join("state"));
    let report = run_check_with_token(&args(&config), Some(TOKEN.to_string()))
        .await
        .expect_err("a configured conversation the bridge does not serve is a silent drop");
    assert!(report.contains("does not serve"), "{report}");
    assert!(report.contains("side"), "{report}");
    assert!(report.contains("FAILED"), "{report}");
}

#[tokio::test]
async fn a_bridge_conversation_the_channel_does_not_declare_fails() {
    let url = serve(bridge(&["main", "extra"], true)).await;
    let dir = temp_dir("conversations-only");
    let config = write_config(&url, &["main"], &dir.join("state"));
    let report = run_check_with_token(&args(&config), Some(TOKEN.to_string()))
        .await
        .expect_err("an undeclared bridge conversation is dropped at the adapter");
    assert!(report.contains("does not declare"), "{report}");
    assert!(report.contains("extra"), "{report}");
}

#[tokio::test]
async fn a_bridge_that_cannot_read_its_spool_fails() {
    let url = serve(bridge(&["main"], false)).await;
    let dir = temp_dir("database");
    let config = write_config(&url, &["main"], &dir.join("state"));
    let report = run_check_with_token(&args(&config), Some(TOKEN.to_string()))
        .await
        .expect_err("an unreadable spool database fails the preflight");
    assert!(report.contains("spool database"), "{report}");
}

#[tokio::test]
async fn a_token_the_bridge_refuses_is_reported_as_unauthorized() {
    let url = serve(bridge(&["main"], true)).await;
    let dir = temp_dir("unauthorized");
    let config = write_config(&url, &["main"], &dir.join("state"));
    let report = run_check_with_token(&args(&config), Some("wrong-token".to_string()))
        .await
        .expect_err("a 401 fails the preflight");
    assert!(report.contains("unauthorized"), "{report}");
}

#[tokio::test]
async fn the_json_mode_renders_a_machine_readable_failure() {
    let url = serve(bridge(&["main", "extra"], true)).await;
    let dir = temp_dir("json");
    let config = write_config(&url, &["main"], &dir.join("state"));
    let mut check = args(&config);
    check.json = true;
    let rendered = run_check_with_token(&check, Some(TOKEN.to_string()))
        .await
        .expect_err("the mismatch is still a failure in json mode");
    let report: Value = serde_json::from_str(&rendered).expect("the failure renders as JSON");
    assert_eq!(report["ok"], json!(false));
    assert_eq!(report["channel"], json!("dsh"));
    assert_eq!(report["conversations_only"], json!(["extra"]));
    assert!(
        report["failures"]
            .as_array()
            .expect("failures is an array")
            .iter()
            .any(|failure| failure
                .as_str()
                .is_some_and(|text| text.contains("does not declare"))),
        "{rendered}"
    );
}

#[tokio::test]
async fn a_missing_token_fails_closed_naming_the_environment_variable() {
    let url = serve(bridge(&["main"], true)).await;
    let dir = temp_dir("token");
    let config = write_config(&url, &["main"], &dir.join("state"));
    let report = run_check_with_token(&args(&config), None)
        .await
        .expect_err("the env-only token is required");
    assert!(report.contains("KIAN_DSH_BRIDGE_TOKEN"), "{report}");
}
