//! The host-owned bundle assembly through the out-of-tree composition root
//! (ADR-112/113): a config that declares the superagent bundle boots through
//! KianExtHost, which links kian-bundle and delegates ExtensionHost::assemble
//! to it, and the server exposes the assembled runtime handle.

mod common;

use std::sync::Arc;

use common::{force_no_proxy, temp_dir};

fn write_superagent_config(dir: &std::path::Path, listen: &str) -> std::path::PathBuf {
    let sqlite = dir.join("kian.sqlite");
    let yaml = format!(
        r#"listen: "{listen}"
storage:
  sqlite: "{}"
agent:
  id: default
  model_slots:
    main:
      provider: mock
      model: mock-model
  tools: ["fs_read"]
agents:
  router:
    id: router
    version: 3
    model_slots:
      router:
        provider: mock
        model: mock-router
    tools: ["spawn_worker", "reply", "deliver_structured"]
  worker:
    id: worker
    version: 7
    model_slots:
      main:
        provider: mock
        model: mock-worker
    tools: ["fs_read", "fs_write", "exec"]
superagent:
  router:
    session_id: "11111111-2222-3333-4444-555555555555"
    agent: router
    slot: router
  worker:
    agent: worker
  subscriptions:
    - channel: mock-im
      match: always
      route: router
  channels:
    mock-im:
      type: mock-im
providers:
  mock:
    base_url: "http://127.0.0.1:9"
    api_key_env: KIAN_E2E_API_KEY
plugins: ["openai-compat", "local-tools", "superagent"]
drain:
  max_iterations: 8
tools:
  root: "{}"
  exec_timeout_ms: 5000
recovery:
  budget:
    tokens: 64
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: unknown
      action: fail
"#,
        sqlite.display(),
        dir.display(),
    );
    let path = dir.join("kian.yaml");
    std::fs::write(&path, yaml).expect("write kian.yaml");
    path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_host_assembles_the_reference_superagent_bundle() {
    force_no_proxy();
    let dir = temp_dir("bundle-assembly");
    let config = write_superagent_config(&dir, "127.0.0.1:0");
    let cfg = kian_cli::config::ServeConfig::load(&config).expect("config loads");
    let server =
        kian_cli::server::Server::from_config_with(cfg, Arc::new(kian_ext_host::KianExtHost))
            .await
            .expect("the out-of-tree host assembles the reference bundle");
    assert!(
        server.bundle_runtime().is_some(),
        "the reference bundle yields its runtime handle through the host-owned assembly"
    );
}
