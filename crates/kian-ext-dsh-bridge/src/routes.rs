//! The bridge ABI routes (CHANNEL-DSH section 3.2): health, updates,
//! panel updates, send and panel send, behind one bearer-token check.
//!
//! Every response is JSON with protocol 1, including failures: the adapter has
//! exactly one error envelope to parse. The bridge never logs or echoes message
//! text or the token, and error details stay redacted (no path, no text).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::Json;
use axum::Router;
use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, Uri, header::AUTHORIZATION};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use thiserror::Error;
use tokio::sync::{Notify, Semaphore};

use crate::abi::{
    BRIDGE_VERSION, CountersHealth, DEFAULT_PAGE_LIMIT, DatabaseHealth, ErrorKind, ErrorResponse,
    HealthResponse, InMessage, MAX_BODY_BYTES, MAX_CLIENT_ID_BYTES, MAX_PAGE_LIMIT, MAX_WAIT_MS,
    MIN_PAGE_LIMIT, PROTOCOL, PanelRow, PanelSendRequest, PanelSendResponse, PanelUpdatesResponse,
    QueueHealth, RetentionHealth, SendRequest, SendResponse, UpdatesResponse,
};
use crate::config::BridgeConfig;
use crate::store::{Direction, Row, Scope, Store, StoreError};

/// The bounded ingest queue depth (section 3.2: 256 rows full => bridge_busy).
pub const INGEST_QUEUE_ROWS: usize = 256;

/// The bridge: configuration, durable store and the process-lifetime counters
/// health reports.
pub struct App {
    pub(crate) config: BridgeConfig,
    pub(crate) store: Store,
    pub(crate) instance_id: String,
    pub(crate) last_served_in: AtomicU64,
    pub(crate) last_served_out: AtomicU64,
    pub(crate) deduplicated: AtomicU64,
    pub(crate) gap_answers: AtomicU64,
    pub(crate) ingest: Semaphore,
    pub(crate) notify: Notify,
}

impl App {
    /// Opens the bridge state and returns the shared app handle.
    pub fn open(config: BridgeConfig) -> Result<Arc<Self>, AppError> {
        let store = Store::open(&config.state_dir, config.retention, now_ms())?;
        Ok(Arc::new(Self {
            config,
            store,
            instance_id: uuid::Uuid::new_v4().to_string(),
            last_served_in: AtomicU64::new(0),
            last_served_out: AtomicU64::new(0),
            deduplicated: AtomicU64::new(0),
            gap_answers: AtomicU64::new(0),
            ingest: Semaphore::new(INGEST_QUEUE_ROWS),
            notify: Notify::new(),
        }))
    }

    /// The ABI router.
    pub fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/v1/health", get(health))
            .route("/v1/updates", get(updates))
            .route("/v1/panel/updates", get(panel_updates))
            .route("/v1/send", post(send))
            .route("/v1/panel/send", post(panel_send))
            .fallback(fallback)
            .with_state(Arc::clone(self))
    }

    /// Prunes rows past retention, using the caller's wall clock.
    pub fn prune(&self, now_ms: i64) -> Result<(), StoreError> {
        self.store.prune(now_ms)
    }
}

/// The GET page parameters (query-string parsed by hand so every failure is
/// still a JSON envelope).
#[derive(Debug, Clone, Copy, Deserialize)]
pub struct UpdatesQuery {
    #[serde(default)]
    pub since_seq: u64,
    #[serde(default = "default_page_limit")]
    pub limit: u64,
    #[serde(default)]
    pub wait_ms: u64,
}

const fn default_page_limit() -> u64 {
    DEFAULT_PAGE_LIMIT
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

async fn health(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    if let Err(response) = authorize(&app, &headers) {
        return response;
    }
    let last_in = app.last_served_in.load(Ordering::SeqCst);
    let last_out = app.last_served_out.load(Ordering::SeqCst);
    let (ready, queue) = match app.store.queue(last_in, last_out) {
        Ok(queue) => (
            true,
            QueueHealth {
                in_pending: queue.in_pending,
                out_pending: queue.out_pending,
                oldest_in_missing_since_ms: queue.oldest_in_missing_since_ms,
            },
        ),
        Err(error) => {
            tracing::error!(error = %error, "bridge queue probe failed");
            (
                false,
                QueueHealth {
                    in_pending: 0,
                    out_pending: 0,
                    oldest_in_missing_since_ms: None,
                },
            )
        }
    };
    let response = HealthResponse {
        protocol: PROTOCOL,
        bridge_version: BRIDGE_VERSION,
        instance_id: app.instance_id.clone(),
        database: DatabaseHealth {
            ready,
            generation: app.store.generation().to_string(),
            path: abbreviate(&app.store.database_path()),
        },
        conversations: app.config.conversations.clone(),
        retention: RetentionHealth {
            in_days: app.config.retention.in_days,
            out_days: app.config.retention.out_days,
            max_rows_per_direction: app.config.retention.max_rows_per_direction,
        },
        queue,
        counters: CountersHealth {
            in_total: app.store.in_total(),
            out_total: app.store.out_total(),
            deduplicated: app.deduplicated.load(Ordering::SeqCst),
            gap_answers: app.gap_answers.load(Ordering::SeqCst),
        },
    };
    (StatusCode::OK, Json(response)).into_response()
}

async fn updates(State(app): State<Arc<App>>, headers: HeaderMap, uri: Uri) -> Response {
    if let Err(response) = authorize(&app, &headers) {
        return response;
    }
    let query = match parse_query(&uri) {
        Ok(query) => query,
        Err(detail) => return error_response(ErrorKind::BadRequest, detail),
    };
    let page = match long_poll(&app, Scope::In, query).await {
        Ok(page) => page,
        Err(response) => return response,
    };
    if page.gap {
        app.gap_answers.fetch_add(1, Ordering::SeqCst);
    }
    app.last_served_in
        .fetch_max(page.next_seq, Ordering::SeqCst);
    let messages: Vec<InMessage> = page
        .rows
        .iter()
        .map(|row| InMessage {
            seq: row.seq,
            event_id: row.event_id.clone().unwrap_or_default(),
            conversation: row.conversation.clone(),
            text: row.text.clone(),
            created_at_ms: row.created_at_ms,
        })
        .collect();
    let response = UpdatesResponse {
        protocol: PROTOCOL,
        generation: app.store.generation().to_string(),
        messages,
        next_seq: page.next_seq,
        has_more: page.has_more,
        gap: page.gap,
    };
    (StatusCode::OK, Json(response)).into_response()
}

async fn panel_updates(State(app): State<Arc<App>>, headers: HeaderMap, uri: Uri) -> Response {
    if let Err(response) = authorize(&app, &headers) {
        return response;
    }
    let query = match parse_query(&uri) {
        Ok(query) => query,
        Err(detail) => return error_response(ErrorKind::BadRequest, detail),
    };
    let page = match long_poll(&app, Scope::Both, query).await {
        Ok(page) => page,
        Err(response) => return response,
    };
    if page.gap {
        app.gap_answers.fetch_add(1, Ordering::SeqCst);
    }
    app.last_served_out
        .fetch_max(page.next_seq, Ordering::SeqCst);
    let rows = page.rows.iter().map(panel_row).collect();
    let response = PanelUpdatesResponse {
        protocol: PROTOCOL,
        generation: app.store.generation().to_string(),
        rows,
        next_seq: page.next_seq,
        has_more: page.has_more,
        gap: page.gap,
    };
    (StatusCode::OK, Json(response)).into_response()
}

async fn send(State(app): State<Arc<App>>, headers: HeaderMap, request: Request) -> Response {
    if let Err(response) = authorize(&app, &headers) {
        return response;
    }
    let value = match read_body(request).await {
        Ok(value) => value,
        Err(response) => return response,
    };
    let request: SendRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(_) => return error_response(ErrorKind::BadRequest, "malformed request body"),
    };
    if let Err(response) = check_protocol(request.protocol) {
        return response;
    }
    let client_id = match request.client_id {
        Some(client_id) if !client_id.trim().is_empty() => client_id,
        _ => return error_response(ErrorKind::BadRequest, "client_id is required"),
    };
    if client_id.len() > MAX_CLIENT_ID_BYTES {
        return error_response(
            ErrorKind::BadRequest,
            format!("client_id exceeds {MAX_CLIENT_ID_BYTES} bytes"),
        );
    }
    if let Err(detail) = validate_conversation(&app, &request.conversation) {
        return error_response(ErrorKind::BadRequest, detail);
    }
    if let Err(detail) = validate_text(&app, &request.text) {
        return error_response(ErrorKind::BadRequest, detail);
    }
    let _permit = match app.ingest.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            return error_response(ErrorKind::BridgeBusy, "ingest queue is full; retry shortly");
        }
    };
    match app
        .store
        .insert_out(&client_id, &request.conversation, &request.text, now_ms())
    {
        Ok(record) => {
            if record.deduplicated {
                app.deduplicated.fetch_add(1, Ordering::SeqCst);
            }
            app.notify.notify_waiters();
            let response = SendResponse {
                protocol: PROTOCOL,
                ok: true,
                message_id: record.message_id,
                seq: record.seq,
                created_at_ms: record.created_at_ms,
                deduplicated: record.deduplicated,
            };
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(error) => store_unavailable(error),
    }
}

async fn panel_send(State(app): State<Arc<App>>, headers: HeaderMap, request: Request) -> Response {
    if let Err(response) = authorize(&app, &headers) {
        return response;
    }
    let value = match read_body(request).await {
        Ok(value) => value,
        Err(response) => return response,
    };
    let request: PanelSendRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(_) => return error_response(ErrorKind::BadRequest, "malformed request body"),
    };
    if let Err(response) = check_protocol(request.protocol) {
        return response;
    }
    let client_id = request
        .client_id
        .filter(|client_id| !client_id.trim().is_empty());
    if let Some(client_id) = client_id.as_deref() {
        if client_id.len() > MAX_CLIENT_ID_BYTES {
            return error_response(
                ErrorKind::BadRequest,
                format!("client_id exceeds {MAX_CLIENT_ID_BYTES} bytes"),
            );
        }
    }
    if let Err(detail) = validate_conversation(&app, &request.conversation) {
        return error_response(ErrorKind::BadRequest, detail);
    }
    if let Err(detail) = validate_text(&app, &request.text) {
        return error_response(ErrorKind::BadRequest, detail);
    }
    let _permit = match app.ingest.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            return error_response(ErrorKind::BridgeBusy, "ingest queue is full; retry shortly");
        }
    };
    match app.store.insert_in(
        &request.conversation,
        &request.text,
        client_id.as_deref(),
        now_ms(),
    ) {
        Ok(record) => {
            if record.deduplicated {
                app.deduplicated.fetch_add(1, Ordering::SeqCst);
            }
            app.notify.notify_waiters();
            let response = PanelSendResponse {
                protocol: PROTOCOL,
                ok: true,
                event_id: record.event_id,
                seq: record.seq,
                created_at_ms: record.created_at_ms,
                deduplicated: record.deduplicated,
            };
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(error) => store_unavailable(error),
    }
}

async fn fallback() -> Response {
    error_response_with_status(
        StatusCode::NOT_FOUND,
        ErrorKind::BadRequest,
        "no such route",
    )
}

fn authorize(app: &App, headers: &HeaderMap) -> Result<(), Response> {
    let provided = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    match provided {
        Some(provided) if constant_time_eq(app.config.token.as_bytes(), provided.as_bytes()) => {
            Ok(())
        }
        _ => Err(error_response(
            ErrorKind::Unauthorized,
            "missing or invalid bearer token",
        )),
    }
}

fn constant_time_eq(expected: &[u8], provided: &[u8]) -> bool {
    if expected.len() != provided.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left, right) in expected.iter().zip(provided) {
        difference |= left ^ right;
    }
    difference == 0
}

fn parse_query(uri: &Uri) -> Result<UpdatesQuery, String> {
    let mut query = UpdatesQuery {
        since_seq: 0,
        limit: DEFAULT_PAGE_LIMIT,
        wait_ms: 0,
    };
    if let Some(raw) = uri.query() {
        for pair in raw.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (key, value) = match pair.split_once('=') {
                Some((key, value)) => (key, value),
                None => (pair, ""),
            };
            match key {
                "since_seq" => {
                    query.since_seq = value
                        .parse()
                        .map_err(|_| "since_seq must be a non-negative integer".to_string())?;
                }
                "limit" => {
                    query.limit = value
                        .parse()
                        .map_err(|_| "limit must be an integer".to_string())?;
                }
                "wait_ms" => {
                    query.wait_ms = value
                        .parse()
                        .map_err(|_| "wait_ms must be a non-negative integer".to_string())?;
                }
                _ => {}
            }
        }
    }
    if !(MIN_PAGE_LIMIT..=MAX_PAGE_LIMIT).contains(&query.limit) {
        return Err(format!(
            "limit must be between {MIN_PAGE_LIMIT} and {MAX_PAGE_LIMIT}"
        ));
    }
    query.wait_ms = query.wait_ms.min(MAX_WAIT_MS);
    Ok(query)
}

async fn long_poll(
    app: &Arc<App>,
    scope: Scope,
    query: UpdatesQuery,
) -> Result<crate::store::Page, Response> {
    let deadline = Instant::now() + Duration::from_millis(query.wait_ms);
    let notified = app.notify.notified();
    tokio::pin!(notified);
    loop {
        let page = match app.store.page(scope, query.since_seq, query.limit) {
            Ok(page) => page,
            Err(error) => return Err(store_unavailable(error)),
        };
        if !page.rows.is_empty() || page.has_more || page.gap || query.wait_ms == 0 {
            return Ok(page);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(page);
        }
        let slice = remaining.min(Duration::from_millis(100));
        tokio::select! {
            () = &mut notified => {}
            () = tokio::time::sleep(slice) => {}
        }
    }
}

async fn read_body(request: Request) -> Result<serde_json::Value, Response> {
    let bytes = match to_bytes(request.into_body(), MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return Err(error_response(
                ErrorKind::TooLarge,
                format!("request body must be at most {MAX_BODY_BYTES} bytes"),
            ));
        }
    };
    serde_json::from_slice(&bytes)
        .map_err(|_| error_response(ErrorKind::BadRequest, "request body is not valid JSON"))
}

fn check_protocol(protocol: Option<u32>) -> Result<(), Response> {
    match protocol {
        None | Some(PROTOCOL) => Ok(()),
        Some(other) => Err(error_response(
            ErrorKind::BadRequest,
            format!("unsupported protocol {other}; this bridge speaks protocol {PROTOCOL}"),
        )),
    }
}

fn validate_conversation(app: &App, conversation: &str) -> Result<(), String> {
    if app
        .config
        .conversations
        .iter()
        .any(|known| known == conversation)
    {
        Ok(())
    } else {
        Err("unknown conversation".to_string())
    }
}

fn validate_text(app: &App, text: &str) -> Result<(), String> {
    if text.trim().is_empty() {
        return Err("text must not be empty".to_string());
    }
    if text.len() > app.config.max_text_bytes {
        return Err(format!(
            "text exceeds max_text_bytes ({})",
            app.config.max_text_bytes
        ));
    }
    Ok(())
}

fn panel_row(row: &Row) -> PanelRow {
    PanelRow {
        seq: row.seq,
        direction: match row.direction {
            Direction::In => "in",
            Direction::Out => "out",
        },
        event_id: row.event_id.clone(),
        client_id: row.client_id.clone(),
        message_id: row.message_id.clone(),
        conversation: row.conversation.clone(),
        text: row.text.clone(),
        created_at_ms: row.created_at_ms,
    }
}

fn store_unavailable(error: StoreError) -> Response {
    tracing::error!(error = %error, "bridge store unavailable");
    error_response(ErrorKind::BridgeUnavailable, "database unavailable")
}

fn error_response(kind: ErrorKind, detail: impl Into<String>) -> Response {
    let status = match kind {
        ErrorKind::Unauthorized => StatusCode::UNAUTHORIZED,
        ErrorKind::BadRequest => StatusCode::BAD_REQUEST,
        ErrorKind::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        ErrorKind::BridgeUnavailable | ErrorKind::BridgeBusy => StatusCode::SERVICE_UNAVAILABLE,
    };
    error_response_with_status(status, kind, detail)
}

fn error_response_with_status(
    status: StatusCode,
    kind: ErrorKind,
    detail: impl Into<String>,
) -> Response {
    (status, Json(ErrorResponse::new(kind, detail))).into_response()
}

fn abbreviate(path: &std::path::Path) -> String {
    let display = path.to_string_lossy();
    match std::env::var("HOME") {
        Ok(home) if !home.is_empty() && display.starts_with(&home) => {
            format!("~{}", &display[home.len()..])
        }
        _ => display.into_owned(),
    }
}

/// Every reason the bridge refuses to start.
#[derive(Debug, Error)]
pub enum AppError {
    #[error("bridge store: {0}")]
    Store(#[from] StoreError),
}
