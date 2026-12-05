//! The bridge ABI (protocol 1): route paths, request/response shapes and the
//! error envelope (CHANNEL-DSH section 3.2, section 15).
//!
//! Protocol 1 allows additive optional response fields, so requests tolerate
//! unknown fields and responses only ever grow. An ABI sample fixture ships in
//! abi/ for every route shape; the adapter ships its own copy and asserts it
//! (section 15).

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The bridge protocol version both sides negotiate on.
pub const PROTOCOL: u32 = 1;

/// The bridge binary version reported by health.
pub const BRIDGE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// The body cap for every POST route.
pub const MAX_BODY_BYTES: usize = 1024 * 1024;

/// The long-poll ceiling: wait_ms is clamped to this.
pub const MAX_WAIT_MS: u64 = 25_000;

/// The page limit the ABI accepts (limit outside 1..=500 is a 400).
pub const MIN_PAGE_LIMIT: u64 = 1;
pub const MAX_PAGE_LIMIT: u64 = 500;

/// The default page size when limit is omitted.
pub const DEFAULT_PAGE_LIMIT: u64 = 200;

/// client_id is bounded to this many bytes (section 3.2).
pub const MAX_CLIENT_ID_BYTES: usize = 128;

/// The limited set of ABI sample fixtures this crate owns.
pub const FIXTURE_NAMES: &[&str] = &[
    "health.response.json",
    "updates.query.json",
    "updates.response.json",
    "panel-updates.query.json",
    "panel-updates.response.json",
    "send.request.json",
    "send.response.json",
    "panel-send.request.json",
    "panel-send.response.json",
    "error.response.json",
];

/// Loads one owned ABI sample fixture. Returns None for an unknown name.
#[must_use]
pub fn fixture(name: &str) -> Option<Value> {
    let raw = match name {
        "health.response.json" => include_str!("../abi/health.response.json"),
        "updates.query.json" => include_str!("../abi/updates.query.json"),
        "updates.response.json" => include_str!("../abi/updates.response.json"),
        "panel-updates.query.json" => include_str!("../abi/panel-updates.query.json"),
        "panel-updates.response.json" => include_str!("../abi/panel-updates.response.json"),
        "send.request.json" => include_str!("../abi/send.request.json"),
        "send.response.json" => include_str!("../abi/send.response.json"),
        "panel-send.request.json" => include_str!("../abi/panel-send.request.json"),
        "panel-send.response.json" => include_str!("../abi/panel-send.response.json"),
        "error.response.json" => include_str!("../abi/error.response.json"),
        _ => return None,
    };
    serde_json::from_str(raw).ok()
}

/// POST /v1/send request (protocol 1).
#[derive(Debug, Clone, Deserialize)]
pub struct SendRequest {
    #[serde(default)]
    pub protocol: Option<u32>,
    #[serde(default)]
    pub client_id: Option<String>,
    pub conversation: String,
    pub text: String,
}

/// POST /v1/panel/send request (protocol 1; client_id is optional).
#[derive(Debug, Clone, Deserialize)]
pub struct PanelSendRequest {
    #[serde(default)]
    pub protocol: Option<u32>,
    #[serde(default)]
    pub client_id: Option<String>,
    pub conversation: String,
    pub text: String,
}

/// GET /v1/health response.
#[derive(Debug, Clone, Serialize)]
pub struct HealthResponse {
    pub protocol: u32,
    pub bridge_version: &'static str,
    pub instance_id: String,
    pub database: DatabaseHealth,
    pub conversations: Vec<String>,
    pub retention: RetentionHealth,
    pub queue: QueueHealth,
    pub counters: CountersHealth,
}

/// The database identity block of health.
#[derive(Debug, Clone, Serialize)]
pub struct DatabaseHealth {
    pub ready: bool,
    pub generation: String,
    pub path: String,
}

/// The configured retention policy block of health.
#[derive(Debug, Clone, Serialize)]
pub struct RetentionHealth {
    pub in_days: u32,
    pub out_days: u32,
    pub max_rows_per_direction: u32,
}

/// The queue block of health.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct QueueHealth {
    pub in_pending: u64,
    pub out_pending: u64,
    pub oldest_in_missing_since_ms: Option<i64>,
}

/// The counters block of health.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct CountersHealth {
    pub in_total: u64,
    pub out_total: u64,
    pub deduplicated: u64,
    pub gap_answers: u64,
}

/// One inbound message in GET /v1/updates.
#[derive(Debug, Clone, Serialize)]
pub struct InMessage {
    pub seq: u64,
    pub event_id: String,
    pub conversation: String,
    pub text: String,
    pub created_at_ms: i64,
}

/// GET /v1/updates response.
#[derive(Debug, Clone, Serialize)]
pub struct UpdatesResponse {
    pub protocol: u32,
    pub generation: String,
    pub messages: Vec<InMessage>,
    pub next_seq: u64,
    pub has_more: bool,
    pub gap: bool,
}

/// One row in the panel timeline (GET /v1/panel/updates). The direction
/// decides which identifiers are present.
#[derive(Debug, Clone, Serialize)]
pub struct PanelRow {
    pub seq: u64,
    pub direction: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    pub conversation: String,
    pub text: String,
    pub created_at_ms: i64,
}

/// GET /v1/panel/updates response.
#[derive(Debug, Clone, Serialize)]
pub struct PanelUpdatesResponse {
    pub protocol: u32,
    pub generation: String,
    pub rows: Vec<PanelRow>,
    pub next_seq: u64,
    pub has_more: bool,
    pub gap: bool,
}

/// POST /v1/send response.
#[derive(Debug, Clone, Serialize)]
pub struct SendResponse {
    pub protocol: u32,
    pub ok: bool,
    pub message_id: String,
    pub seq: u64,
    pub created_at_ms: i64,
    pub deduplicated: bool,
}

/// POST /v1/panel/send response.
#[derive(Debug, Clone, Serialize)]
pub struct PanelSendResponse {
    pub protocol: u32,
    pub ok: bool,
    pub event_id: String,
    pub seq: u64,
    pub created_at_ms: i64,
    pub deduplicated: bool,
}

/// The error envelope every failing route returns (always JSON).
#[derive(Debug, Clone, Serialize)]
pub struct ErrorResponse {
    pub protocol: u32,
    pub ok: bool,
    pub kind: &'static str,
    pub detail: String,
    pub retry_safe: bool,
}

impl ErrorResponse {
    /// A redacted, short error envelope.
    #[must_use]
    pub fn new(kind: ErrorKind, detail: impl Into<String>) -> Self {
        Self {
            protocol: PROTOCOL,
            ok: false,
            kind: kind.as_str(),
            detail: detail.into(),
            retry_safe: true,
        }
    }
}

/// The limited error-kind vocabulary (section 3.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    Unauthorized,
    BadRequest,
    TooLarge,
    BridgeUnavailable,
    BridgeBusy,
}

impl ErrorKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unauthorized => "unauthorized",
            Self::BadRequest => "bad_request",
            Self::TooLarge => "too_large",
            Self::BridgeUnavailable => "bridge_unavailable",
            Self::BridgeBusy => "bridge_busy",
        }
    }
}

/// The typed request shape a fixture asserts (deserialize without a body).
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_fixture_parses_and_carries_its_shape() {
        for name in FIXTURE_NAMES {
            let value = fixture(name).unwrap_or_else(|| panic!("fixture {name} must parse"));
            assert!(value.is_object(), "fixture {name} must be a JSON object");
        }
    }

    #[test]
    fn response_fixtures_speak_protocol_one() {
        for name in FIXTURE_NAMES {
            if !name.ends_with(".response.json") {
                continue;
            }
            let value = fixture(name).expect("fixture");
            assert_eq!(value["protocol"], Value::from(PROTOCOL), "{name}");
        }
    }

    #[test]
    fn request_fixtures_parse_into_the_typed_requests() {
        let send: SendRequest =
            serde_json::from_value(fixture("send.request.json").expect("send request"))
                .expect("send request parses");
        assert_eq!(send.protocol, Some(PROTOCOL));
        assert!(send.client_id.is_some());
        let panel: PanelSendRequest =
            serde_json::from_value(fixture("panel-send.request.json").expect("panel request"))
                .expect("panel request parses");
        assert!(panel.client_id.is_none());
        let updates: crate::routes::UpdatesQuery =
            serde_json::from_value(fixture("updates.query.json").expect("updates query"))
                .expect("updates query parses");
        assert_eq!(updates.since_seq, 120);
    }
}
