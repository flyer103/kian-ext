//! The DSH bridge ABI client (CHANNEL-DSH §3.2; ADR-133).
//!
//! The bridge is a separate daemon on the Mac (out of the kernel and out of
//! this adapter's process). This module owns exactly the wire contract:
//! `GET /v1/health`, `GET /v1/updates` and `POST /v1/send`, each behind a
//! bearer token. The token is never rendered: no `Debug` derive.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The one protocol version this adapter speaks.
pub const PROTOCOL: u64 = 1;

/// The bridge's cap on a held long poll (`wait_ms`).
pub const MAX_WAIT_MS: u64 = 25_000;

/// The bridge's cap on one delivery's text, in bytes.
pub const MAX_TEXT_BYTES: usize = 64 * 1024;

/// Why a bridge call failed — pre-aligned with the seam's closed vocabulary
/// so classification never parses strings.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BridgeError {
    #[error("dsh bridge unauthorized (check KIAN_DSH_BRIDGE_TOKEN against the bridge token file)")]
    Unauthorized,
    #[error("dsh bridge unreachable: {0}")]
    Unreachable(String),
    #[error("dsh bridge request timed out")]
    Timeout,
    #[error("dsh bridge database unreadable: {0}")]
    DatabaseUnreadable(String),
    /// A send refusal with the bridge's delivery disposition.
    #[error("dsh bridge refused the send ({kind}): {detail}")]
    SendRejected {
        kind: String,
        detail: String,
        retry_safe: bool,
    },
    #[error("dsh bridge response malformed: {0}")]
    Malformed(String),
}

/// `GET /v1/health` — the preflight surface (`kian-ext-host dsh check`).
/// Every field but the protocol is defaulted: the bridge is an independent
/// process and an unknown extra key is not a reason to refuse a preflight.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Health {
    pub protocol: u64,
    #[serde(default)]
    pub bridge_version: String,
    #[serde(default)]
    pub instance_id: String,
    #[serde(default)]
    pub database: DatabaseHealth,
    #[serde(default)]
    pub conversations: Vec<String>,
    #[serde(default)]
    pub retention: Retention,
    #[serde(default)]
    pub queue: QueueDepth,
    #[serde(default)]
    pub counters: Counters,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DatabaseHealth {
    #[serde(default)]
    pub ready: bool,
    #[serde(default)]
    pub generation: String,
    #[serde(default)]
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Retention {
    #[serde(default)]
    pub in_days: u64,
    #[serde(default)]
    pub out_days: u64,
    #[serde(default)]
    pub max_rows_per_direction: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct QueueDepth {
    #[serde(default)]
    pub in_pending: u64,
    #[serde(default)]
    pub out_pending: u64,
    #[serde(default)]
    pub oldest_in_missing_since_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Counters {
    #[serde(default)]
    pub in_total: u64,
    #[serde(default)]
    pub out_total: u64,
    #[serde(default)]
    pub deduplicated: u64,
    #[serde(default)]
    pub gap_answers: u64,
}

/// `GET /v1/updates` — one exclusive-cursor page of inbound panel messages.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct UpdatesBatch {
    pub protocol: u64,
    #[serde(default)]
    pub generation: String,
    #[serde(default)]
    pub messages: Vec<Update>,
    #[serde(default)]
    pub next_seq: u64,
    #[serde(default)]
    pub has_more: bool,
    #[serde(default)]
    pub gap: bool,
}

/// One inbound panel message (the bridge's reduced shape: no policy).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Update {
    pub seq: u64,
    pub event_id: String,
    pub conversation: String,
    pub text: String,
    #[serde(default)]
    pub created_at_ms: u64,
}

/// `POST /v1/send` — one outbound text message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SendRequest {
    pub protocol: u64,
    pub client_id: String,
    pub conversation: String,
    pub text: String,
}

impl SendRequest {
    #[must_use]
    pub fn new(
        client_id: impl Into<String>,
        conversation: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        Self {
            protocol: PROTOCOL,
            client_id: client_id.into(),
            conversation: conversation.into(),
            text: text.into(),
        }
    }
}

/// The bridge's send receipt: `client_id`-keyed, so a retry answers from
/// the bridge's observed-result cache instead of sending twice.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SendOk {
    #[serde(default)]
    pub protocol: u64,
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub message_id: String,
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub created_at_ms: u64,
    #[serde(default)]
    pub deduplicated: bool,
}

/// The bridge's refusal envelope (`kind` is the closed vocabulary of §3.2).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct SendErr {
    #[serde(default)]
    kind: String,
    #[serde(default)]
    detail: String,
    #[serde(default)]
    retry_safe: bool,
}

/// The bridge ABI client. Cheap to clone (a `reqwest::Client` inside); the
/// token is never rendered because the struct has no `Debug` derive.
#[derive(Clone)]
pub struct BridgeClient {
    http: reqwest::Client,
    base: String,
    token: String,
}

impl BridgeClient {
    /// Builds the client over an `http(s)://host[:port]` base.
    pub fn new(base: impl Into<String>, token: impl Into<String>) -> Result<Self, BridgeError> {
        let base = base.into().trim().trim_end_matches('/').to_string();
        let http = reqwest::Client::builder()
            .build()
            .map_err(|e| BridgeError::Unreachable(e.to_string()))?;
        Ok(Self {
            http,
            base,
            token: token.into(),
        })
    }

    /// `GET /v1/updates` — the exclusive-cursor long poll. The bridge holds
    /// the request up to `wait_ms`; `timeout` must exceed it.
    pub async fn updates(
        &self,
        since_seq: u64,
        limit: u32,
        wait_ms: u64,
        timeout: Duration,
    ) -> Result<UpdatesBatch, BridgeError> {
        let url = format!(
            "{}/v1/updates?since_seq={since_seq}&limit={limit}&wait_ms={wait_ms}",
            self.base
        );
        let response = self
            .http
            .get(url)
            .bearer_auth(&self.token)
            .timeout(timeout)
            .send()
            .await
            .map_err(map_reqwest)?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            return Err(BridgeError::Unauthorized);
        }
        if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            return Err(BridgeError::DatabaseUnreadable(
                error_detail(response).await,
            ));
        }
        if !response.status().is_success() {
            return Err(BridgeError::Unreachable(format!(
                "bridge answered HTTP {}",
                response.status()
            )));
        }
        let batch: UpdatesBatch = response
            .json()
            .await
            .map_err(|e| BridgeError::Malformed(e.to_string()))?;
        if batch.protocol != PROTOCOL {
            return Err(BridgeError::Malformed(format!(
                "bridge protocol {} (this adapter speaks {PROTOCOL})",
                batch.protocol
            )));
        }
        Ok(batch)
    }

    /// `POST /v1/send` — one text message, keyed by `client_id`.
    pub async fn send(
        &self,
        request: &SendRequest,
        timeout: Duration,
    ) -> Result<SendOk, BridgeError> {
        let url = format!("{}/v1/send", self.base);
        let response = self
            .http
            .post(url)
            .bearer_auth(&self.token)
            .json(request)
            .timeout(timeout)
            .send()
            .await
            .map_err(map_reqwest)?;
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err(BridgeError::Unauthorized);
        }
        if status.is_success() {
            let ok: SendOk = response
                .json()
                .await
                .map_err(|e| BridgeError::Malformed(e.to_string()))?;
            if ok.protocol != PROTOCOL {
                return Err(BridgeError::Malformed(format!(
                    "bridge protocol {} (this adapter speaks {PROTOCOL})",
                    ok.protocol
                )));
            }
            return Ok(ok);
        }
        if status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            // The bridge is alive but its queue is not writable
            // (busy/unavailable): retry-safe by construction.
            return Err(BridgeError::Unreachable(format!(
                "bridge unavailable (HTTP {status})"
            )));
        }
        match response.json::<SendErr>().await {
            Ok(body) if !body.kind.is_empty() => Err(BridgeError::SendRejected {
                kind: body.kind,
                detail: body.detail,
                retry_safe: body.retry_safe,
            }),
            _ => Err(BridgeError::Malformed(format!(
                "send refusal HTTP {status} without a disposition body"
            ))),
        }
    }

    /// `GET /v1/health` — the preflight surface.
    pub async fn health(&self, timeout: Duration) -> Result<Health, BridgeError> {
        let url = format!("{}/v1/health", self.base);
        let response = self
            .http
            .get(url)
            .bearer_auth(&self.token)
            .timeout(timeout)
            .send()
            .await
            .map_err(map_reqwest)?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            return Err(BridgeError::Unauthorized);
        }
        if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            return Err(BridgeError::DatabaseUnreadable(
                error_detail(response).await,
            ));
        }
        if !response.status().is_success() {
            return Err(BridgeError::Unreachable(format!(
                "bridge health answered HTTP {}",
                response.status()
            )));
        }
        let health: Health = response
            .json()
            .await
            .map_err(|e| BridgeError::Malformed(e.to_string()))?;
        if health.protocol != PROTOCOL {
            return Err(BridgeError::Malformed(format!(
                "bridge protocol {} (this adapter speaks {PROTOCOL})",
                health.protocol
            )));
        }
        Ok(health)
    }
}

/// Reads a refusal body's `detail` without ever rendering request headers.
async fn error_detail(response: reqwest::Response) -> String {
    match response.json::<SendErr>().await {
        Ok(body) if !body.detail.is_empty() => body.detail,
        _ => "bridge reports its database is unreadable".to_string(),
    }
}

fn map_reqwest(error: reqwest::Error) -> BridgeError {
    if error.is_timeout() {
        BridgeError::Timeout
    } else {
        BridgeError::Unreachable(error.without_url().to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEALTH_WITH_EMPTY_QUEUE: &str = r#"{"protocol":1,"bridge_version":"0.1.0","instance_id":"i","database":{"ready":true,"generation":"g","path":"p"},"conversations":["main"],"retention":{"in_days":7,"out_days":30,"max_rows_per_direction":5000},"queue":{"in_pending":0,"out_pending":0,"oldest_in_missing_since_ms":null},"counters":{"in_total":0,"out_total":0,"deduplicated":0,"gap_answers":0}}"#;

    #[test]
    fn an_empty_queue_decodes_the_bridges_null_oldest_timestamp() {
        let health: Health =
            serde_json::from_str(HEALTH_WITH_EMPTY_QUEUE).expect("bridge health decodes");
        assert_eq!(health.protocol, PROTOCOL);
        assert_eq!(health.queue.in_pending, 0);
        assert_eq!(health.queue.oldest_in_missing_since_ms, None);
        assert_eq!(health.conversations, vec!["main".to_string()]);
    }

    #[test]
    fn a_waiting_queue_decodes_its_oldest_timestamp() {
        let raw = HEALTH_WITH_EMPTY_QUEUE.replace(
            "\"oldest_in_missing_since_ms\":null",
            "\"oldest_in_missing_since_ms\":1700000000000",
        );
        let health: Health = serde_json::from_str(&raw).expect("bridge health decodes");
        assert_eq!(
            health.queue.oldest_in_missing_since_ms,
            Some(1_700_000_000_000)
        );
    }
}
