//! DshChannel — the DSH channel transport, out of the kernel: an HTTP
//! ChannelAdapter over the Mac bridge ABI (CHANNEL-DSH, ADR-100/133).
//!
//! Out of the kernel (ADR-100): the kernel keeps the ChannelAdapter seam and
//! the channel semantics; this crate owns the transport and reaches no
//! execution surface. The adapter talks only to a loopback bridge over HTTP;
//! the bridge is a separate daemon on the owner's Mac (CHANNEL-DSH section 3).
//!
//! - Receive — one long-poll loop over GET /v1/updates. The topics table is
//!   the receive allowlist: an update whose conversation is not a key is an
//!   honest drop with an audit line, never a fallback topic. event_id is the
//!   bridge-minted idempotency key; a bounded in-memory ring fronts the
//!   durable admission guard. The seq cursor is in-memory only and starts at
//!   0 = the bridge's bounded tail replay (sections 5.4 and 9).
//! - Send — store-and-forward: send() inserts one row into the adapter's own
//!   spool (state_dir/outbox.sqlite) and answers a receipt at the insert (the
//!   durability point, ADR-133 D3). A FIFO flusher drains the spool over
//!   POST /v1/send; a bridge outage leaves rows for a later attempt instead of
//!   losing them, and a keyed delivery keeps one deterministic client_id
//!   across the kernel outbox's bounded retry.
//! - Degradation — bridge unreachable/unauthorized/unreadable are honest
//!   audit lines plus the seam's closed error vocabulary (sections 5.4 and
//!   6.4); a full spool answers Unavailable so the kernel retries instead of
//!   dropping.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use kian_abi::seams::{ChannelAdapter, ChannelDelivery, ChannelError, ChannelEvent, SendReceipt};
use serde_json::{Value, json};
use tokio::sync::watch;
use tracing::{debug, warn};

pub mod bridge;
pub mod config;
pub mod delivery;
pub mod spool;

pub use config::{DshSection, DshSectionError};

use bridge::{BridgeClient, BridgeError, SendRequest, Update};
use delivery::{keyed_client_id, validate_delivery_key};
use spool::{SPOOL_MAX_ROWS, Spool, SpoolError};

/// The extension channel type a type: dsh config declares.
pub const DSH_CHANNEL_TYPE: &str = "dsh";

/// The env-only bridge token (assembly input; never in kian.yaml).
pub const BRIDGE_TOKEN_ENV: &str = "KIAN_DSH_BRIDGE_TOKEN";

/// The local Mac bridge base URL (the SSH forward exposes it on loopback).
pub const DEFAULT_BRIDGE_URL: &str = "http://127.0.0.1:7421";

/// One subscriber's bounded queue; a slow consumer drops its own copies.
pub const SUBSCRIBER_CAPACITY: usize = 256;

/// In-memory front of the durable event_id admission guard.
pub const SEEN_RING_CAPACITY: usize = 512;

/// The default long-poll hold (the bridge ABI caps it at 25 s).
pub const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_millis(bridge::MAX_WAIT_MS);

/// Extra request headroom above the long-poll hold.
pub const POLL_DEADLINE_GRACE: Duration = Duration::from_secs(10);

/// Backoff between empty/failed polls.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// One-shot send deadline.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// How long an undelivered spool row may live before it is dropped honestly.
pub const DEFAULT_SPOOL_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Receive-side backoff on a transient bridge failure.
pub const DEFAULT_BACKOFF_START: Duration = Duration::from_secs(2);
pub const DEFAULT_BACKOFF_CAP: Duration = Duration::from_secs(30);

/// How long a paused (unauthorized/protocol) driver waits before retrying.
pub const PAUSED_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Flusher retry backoff on a transient send failure.
pub const RETRY_BASE_DELAY: Duration = Duration::from_secs(2);
pub const RETRY_MAX_DELAY: Duration = Duration::from_secs(60);

/// Updates page size requested from the bridge.
pub const UPDATES_PAGE_LIMIT: u32 = 50;

/// Spool rows drained per flush pass.
pub const FLUSHER_BATCH: usize = 32;

/// The text cap (a delivery above it is refused, never split — section 6.1).
pub const DEFAULT_MAX_TEXT_BYTES: usize = bridge::MAX_TEXT_BYTES;

/// The kernel's delivery_key bound (ADR-089).
pub const DELIVERY_KEY_MAX_BYTES: usize = 256;

/// Runtime-config refusals (fail-closed at assembly).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DshError {
    #[error("dsh bridge url must be an http(s) URL, got {0}")]
    BadBridgeUrl(String),
    #[error("dsh topic-mapping table must declare at least one conversation")]
    NoTopics,
    #[error("dsh topic-mapping entry refused: {0}")]
    BadTopicEntry(String),
    #[error("dsh bridge token must not be empty (KIAN_DSH_BRIDGE_TOKEN)")]
    EmptyToken,
    #[error("dsh state_dir is unusable: {0}")]
    BadStateDir(String),
    #[error("dsh timing: {0}")]
    BadTiming(String),
    #[error("dsh max_text_bytes must be between 1024 and 65536, got {0}")]
    BadTextLimit(usize),
}

/// The adapter's runtime config (the validated dsh: section + the env-only
/// token).
#[derive(Debug, Clone, PartialEq)]
pub struct DshConfig {
    pub bridge_url: String,
    pub token: String,
    /// Conversation -> routing topic: the receive allowlist and the only
    /// conversations a delivery may target.
    pub topics: BTreeMap<String, String>,
    pub state_dir: PathBuf,
    pub poll_timeout: Duration,
    pub poll_deadline: Duration,
    pub poll_interval: Duration,
    pub request_timeout: Duration,
    pub spool_retention: Duration,
    pub max_text_bytes: usize,
}

impl DshConfig {
    /// A config with the section-7.1 defaults; the caller overrides timing
    /// knobs and then calls validate.
    #[must_use]
    pub fn new(
        bridge_url: impl Into<String>,
        token: impl Into<String>,
        topics: BTreeMap<String, String>,
        state_dir: PathBuf,
    ) -> Self {
        Self {
            bridge_url: bridge_url.into(),
            token: token.into(),
            topics,
            state_dir,
            poll_timeout: DEFAULT_POLL_TIMEOUT,
            poll_deadline: DEFAULT_POLL_TIMEOUT + POLL_DEADLINE_GRACE,
            poll_interval: DEFAULT_POLL_INTERVAL,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            spool_retention: DEFAULT_SPOOL_RETENTION,
            max_text_bytes: DEFAULT_MAX_TEXT_BYTES,
        }
    }

    /// Fail-closed validation; recomputes the poll deadline from the hold.
    pub fn validate(mut self) -> Result<Self, DshError> {
        if !is_http_base(&self.bridge_url) {
            return Err(DshError::BadBridgeUrl(self.bridge_url.clone()));
        }
        if self.token.trim().is_empty() {
            return Err(DshError::EmptyToken);
        }
        if self.topics.is_empty() {
            return Err(DshError::NoTopics);
        }
        for (conversation, topic) in &self.topics {
            if conversation.trim().is_empty() || conversation.trim() != conversation {
                return Err(DshError::BadTopicEntry(format!(
                    "conversation {conversation} must be non-empty and carry no surrounding whitespace"
                )));
            }
            if topic.trim().is_empty() {
                return Err(DshError::BadTopicEntry(format!(
                    "conversation {conversation} maps to an empty topic"
                )));
            }
        }
        if self.state_dir.as_os_str().is_empty() {
            return Err(DshError::BadStateDir("the path is empty".to_string()));
        }
        if self.poll_timeout.is_zero() || self.poll_timeout > DEFAULT_POLL_TIMEOUT {
            return Err(DshError::BadTiming(format!(
                "poll_timeout_ms must be between 1 and {}, got {}",
                bridge::MAX_WAIT_MS,
                self.poll_timeout.as_millis()
            )));
        }
        if self.request_timeout.is_zero() {
            return Err(DshError::BadTiming(
                "request_timeout_ms must be positive".to_string(),
            ));
        }
        if !(1024..=DEFAULT_MAX_TEXT_BYTES).contains(&self.max_text_bytes) {
            return Err(DshError::BadTextLimit(self.max_text_bytes));
        }
        self.poll_deadline = self.poll_timeout + POLL_DEADLINE_GRACE;
        Ok(self)
    }
}

struct Inner {
    name: String,
    config: DshConfig,
    client: BridgeClient,
    spool: Spool,
    subscribers: Mutex<Vec<tokio::sync::mpsc::Sender<ChannelEvent>>>,
    started: AtomicBool,
    paused: AtomicBool,
    paused_reason: Mutex<Option<String>>,
    default_target_audited: AtomicBool,
    dropped_full: AtomicU64,
    drops: AtomicU64,
    gaps: AtomicU64,
    shutdown_tx: watch::Sender<bool>,
}

impl Inner {
    /// Sets/clears the paused flag; true iff the driver was already paused
    /// before this call (so a resume is audited exactly once).
    fn set_paused(&self, reason: Option<String>) -> bool {
        let was_paused = self.paused.swap(reason.is_some(), Ordering::SeqCst);
        *self.paused_reason.lock().expect("dsh channel lock") = reason;
        was_paused
    }
}

/// The DSH channel adapter: one long-poll receive driver plus one
/// store-and-forward flush driver, both spawned once on first subscribe/send.
#[derive(Clone)]
pub struct DshChannel {
    inner: Arc<Inner>,
}

impl DshChannel {
    /// Builds the adapter: validates the runtime config, opens the bridge
    /// client, opens the durable spool. A missing/unusable spool directory or
    /// a bad bridge URL fails closed here, at assembly.
    pub fn new(name: impl Into<String>, config: DshConfig) -> Result<Self, DshError> {
        let config = config.validate()?;
        let client = BridgeClient::new(&config.bridge_url, config.token.clone())
            .map_err(|error| DshError::BadBridgeUrl(error.to_string()))?;
        let spool = Spool::open(&config.state_dir, config.spool_retention)
            .map_err(|error| DshError::BadStateDir(error.to_string()))?;
        let (shutdown_tx, _) = watch::channel(false);
        Ok(Self {
            inner: Arc::new(Inner {
                name: name.into(),
                config,
                client,
                spool,
                subscribers: Mutex::new(Vec::new()),
                started: AtomicBool::new(false),
                paused: AtomicBool::new(false),
                paused_reason: Mutex::new(None),
                default_target_audited: AtomicBool::new(false),
                dropped_full: AtomicU64::new(0),
                drops: AtomicU64::new(0),
                gaps: AtomicU64::new(0),
                shutdown_tx,
            }),
        })
    }

    /// The configured channel name (the map key under superagent.channels).
    #[must_use]
    pub fn channel_name(&self) -> &str {
        &self.inner.name
    }

    /// The validated runtime config.
    #[must_use]
    pub fn config(&self) -> &DshConfig {
        &self.inner.config
    }

    /// Whether the driver is paused (unauthorized / unreadable bridge).
    #[must_use]
    pub fn paused(&self) -> bool {
        self.inner.paused.load(Ordering::SeqCst)
    }

    /// The pause reason, when paused.
    #[must_use]
    pub fn paused_reason(&self) -> Option<String> {
        self.inner
            .paused_reason
            .lock()
            .expect("dsh channel lock")
            .clone()
    }

    /// Events dropped because a subscriber's queue was full.
    #[must_use]
    pub fn dropped_full(&self) -> u64 {
        self.inner.dropped_full.load(Ordering::Relaxed)
    }

    /// Inbound updates dropped by a receive rule (section 5.3).
    #[must_use]
    pub fn dropped_events(&self) -> u64 {
        self.inner.drops.load(Ordering::Relaxed)
    }

    /// Gap answers observed from the bridge (sections 3.3 and 9).
    #[must_use]
    pub fn gap_events(&self) -> u64 {
        self.inner.gaps.load(Ordering::Relaxed)
    }

    /// Rows currently spooled (diagnostics/tests).
    #[must_use]
    pub fn spool_count(&self) -> u64 {
        self.inner
            .spool
            .count()
            .map(|count| count as u64)
            .unwrap_or_default()
    }

    /// Pauses (or resumes, with None) the receive driver. True iff it was
    /// already paused.
    pub fn pause(&self, reason: Option<String>) -> bool {
        self.inner.set_paused(reason)
    }

    /// Stops both drivers (bounded: they only observe the signal).
    pub fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(true);
    }

    /// A receiver for the shutdown signal.
    #[must_use]
    pub fn shutdown_signal(&self) -> watch::Receiver<bool> {
        self.inner.shutdown_tx.subscribe()
    }

    /// Starts the receive and flush drivers exactly once.
    fn start_driver(&self) {
        if self.inner.started.swap(true, Ordering::SeqCst) {
            return;
        }
        let poll_inner = Arc::clone(&self.inner);
        let poll_shutdown = self.shutdown_signal();
        tokio::spawn(async move { run(poll_inner, poll_shutdown).await });
        let flush_inner = Arc::clone(&self.inner);
        let flush_shutdown = self.shutdown_signal();
        tokio::spawn(async move { run_flusher(flush_inner, flush_shutdown).await });
    }
}

impl ChannelAdapter for DshChannel {
    fn subscribe(&self) -> BoxStream<'static, ChannelEvent> {
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_CAPACITY);
        self.inner
            .subscribers
            .lock()
            .expect("dsh channel lock")
            .push(tx);
        self.start_driver();
        futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|event| (event, rx))
        })
        .boxed()
    }

    fn send(&self, out: ChannelDelivery) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
        let channel = self.clone();
        Box::pin(async move {
            channel.start_driver();
            send_delivery(&channel.inner, &out).await
        })
    }

    fn supports_delivery_idempotency(&self) -> bool {
        true
    }
}

// ---------------------------------------------------------------------------
// Receive: driver + mapping (the pure mapping is the unit-test surface)
// ---------------------------------------------------------------------------

/// The receive driver. Never returns on a bridge failure: the kernel does not
/// re-subscribe when a stream ends (section 5.4), so this loop owns
/// reconnection.
async fn run(inner: Arc<Inner>, mut shutdown: watch::Receiver<bool>) {
    let mut cursor: u64 = 0;
    let mut generation = String::new();
    let mut backoff = Backoff::new(DEFAULT_BACKOFF_START, DEFAULT_BACKOFF_CAP);
    let mut seen = SeenRing::new(SEEN_RING_CAPACITY);
    loop {
        if *shutdown.borrow() {
            debug!(target: "kian::dsh_channel", channel = %inner.name, "dsh: receive driver stopped");
            return;
        }
        let wait_ms = inner.config.poll_timeout.as_millis() as u64;
        let requested = tokio::select! {
            biased;
            _ = shutdown.changed() => None,
            batch = inner
                .client
                .updates(cursor, UPDATES_PAGE_LIMIT, wait_ms, inner.config.poll_deadline) => Some(batch),
        };
        let Some(result) = requested else {
            debug!(target: "kian::dsh_channel", channel = %inner.name, "dsh: receive driver stopped");
            return;
        };
        match result {
            Ok(batch) => {
                backoff.reset();
                if inner.paused.load(Ordering::SeqCst) {
                    inner.set_paused(None);
                    warn!(
                        target: "kian::dsh_channel",
                        channel = %inner.name,
                        "dsh audit: bridge polling recovered; the driver resumed"
                    );
                }
                if batch.generation != generation {
                    if !generation.is_empty() {
                        warn!(
                            target: "kian::dsh_channel",
                            channel = %inner.name,
                            previous = %generation,
                            current = %batch.generation,
                            "dsh audit: bridge generation changed; the cursor restarts from the bridge tail replay"
                        );
                    }
                    generation = batch.generation;
                }
                if batch.gap {
                    inner.gaps.fetch_add(1, Ordering::Relaxed);
                    warn!(
                        target: "kian::dsh_channel",
                        channel = %inner.name,
                        since_seq = cursor,
                        "dsh audit: bridge answered a cursor gap; continuing from its next_seq, never fabricating the missing rows"
                    );
                }
                let empty = batch.messages.is_empty();
                for update in &batch.messages {
                    match map_update(&inner.name, &inner.config.topics, update) {
                        Mapping::Event(event) => {
                            if !seen.insert(event.event_id.clone()) {
                                warn!(
                                    target: "kian::dsh_channel",
                                    channel = %inner.name,
                                    event_id = %event.event_id,
                                    "dsh audit: duplicate event_id in the tail replay; not surfaced twice"
                                );
                                continue;
                            }
                            fan_out(&inner, event);
                        }
                        Mapping::Drop(reason) => {
                            inner.drops.fetch_add(1, Ordering::Relaxed);
                            warn!(
                                target: "kian::dsh_channel",
                                channel = %inner.name,
                                seq = update.seq,
                                reason = reason.as_str(),
                                "dsh audit: inbound update dropped by a receive rule"
                            );
                        }
                    }
                }
                let previous = cursor;
                if batch.gap {
                    // A gap means the cursor cannot be resumed where it stands: it is
                    // ahead of the bridge position (the database was replaced) or it
                    // predates pruned rows. Follow the bridge's next_seq so the loop
                    // always makes progress; the kernel dedupes by event_id.
                    cursor = batch.next_seq;
                } else {
                    cursor = cursor.max(batch.next_seq);
                }
                let stalled = batch.gap && empty && previous == cursor;
                let delay = if stalled {
                    PAUSED_RETRY_DELAY
                } else {
                    inner.config.poll_interval
                };
                if empty && !sleep_or_shutdown(delay, &mut shutdown).await {
                    debug!(target: "kian::dsh_channel", channel = %inner.name, "dsh: receive driver stopped");
                    return;
                }
            }
            Err(BridgeError::Timeout) => {
                if !sleep_or_shutdown(inner.config.poll_interval, &mut shutdown).await {
                    return;
                }
            }
            Err(error) => {
                let pause = matches!(
                    error,
                    BridgeError::Unauthorized
                        | BridgeError::DatabaseUnreadable(_)
                        | BridgeError::Malformed(_)
                );
                if pause {
                    inner.set_paused(Some(error.to_string()));
                    warn!(
                        target: "kian::dsh_channel",
                        channel = %inner.name,
                        error = %error,
                        "dsh audit: bridge polling paused; retrying in {}s",
                        PAUSED_RETRY_DELAY.as_secs()
                    );
                    if !sleep_or_shutdown(PAUSED_RETRY_DELAY, &mut shutdown).await {
                        return;
                    }
                } else {
                    let was_paused = inner.set_paused(Some(error.to_string()));
                    if !was_paused {
                        warn!(
                            target: "kian::dsh_channel",
                            channel = %inner.name,
                            error = %error,
                            "dsh audit: bridge polling failed; backing off"
                        );
                    }
                    if !sleep_or_shutdown(backoff.next(), &mut shutdown).await {
                        return;
                    }
                }
            }
        }
    }
}

/// Why a bridge update did not become a ChannelEvent (each drop is one audit
/// line plus one counter, section 5.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DshDrop {
    NoEventId,
    UnknownConversation,
    EmptyText,
}

impl DshDrop {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            DshDrop::NoEventId => "no_event_id",
            DshDrop::UnknownConversation => "unknown_conversation",
            DshDrop::EmptyText => "empty_text",
        }
    }
}

/// The outcome of mapping one bridge update (sections 5.1 and 5.3).
#[derive(Debug, Clone, PartialEq)]
pub enum Mapping {
    Event(ChannelEvent),
    Drop(DshDrop),
}

/// One bridge update -> one ChannelEvent (or one honest drop). Pure.
#[must_use]
pub fn map_update(channel: &str, topics: &BTreeMap<String, String>, update: &Update) -> Mapping {
    if update.event_id.trim().is_empty() {
        return Mapping::Drop(DshDrop::NoEventId);
    }
    let Some(topic) = topics.get(&update.conversation) else {
        return Mapping::Drop(DshDrop::UnknownConversation);
    };
    if update.text.trim().is_empty() {
        return Mapping::Drop(DshDrop::EmptyText);
    }
    Mapping::Event(ChannelEvent {
        channel: channel.to_string(),
        event_id: update.event_id.clone(),
        topic: Some(topic.clone()),
        sender: Some(json!({"id": "owner"})),
        group: None,
        payload: json!({
            "text": update.text,
            "created_at_ms": update.created_at_ms,
            "conversation": update.conversation,
            "sender_id": "owner",
            "reply_target": {"conversation": update.conversation},
        }),
        ts_ms: update.created_at_ms,
    })
}

// ---------------------------------------------------------------------------
// Send: store-and-forward (the spool insert is the receipt, section 6.4)
// ---------------------------------------------------------------------------

/// The flush driver: drains due spool rows in FIFO order over POST /v1/send.
/// Never returns on a bridge failure.
async fn run_flusher(inner: Arc<Inner>, mut shutdown: watch::Receiver<bool>) {
    let mut backoff = Backoff::new(DEFAULT_BACKOFF_START, DEFAULT_BACKOFF_CAP);
    'flush: loop {
        if *shutdown.borrow() {
            debug!(target: "kian::dsh_channel", channel = %inner.name, "dsh: flush driver stopped");
            return;
        }
        let now = now_ms();
        match inner.spool.purge(now) {
            Ok(removed) if removed > 0 => {
                warn!(
                    target: "kian::dsh_channel",
                    channel = %inner.name,
                    rows = removed,
                    "dsh audit: spool rows passed spool_retention_days and were dropped"
                );
            }
            Ok(_) => {}
            Err(error) => {
                warn!(
                    target: "kian::dsh_channel",
                    channel = %inner.name,
                    error = %error,
                    "dsh audit: spool purge failed"
                );
            }
        }
        let rows = match inner.spool.due(now, FLUSHER_BATCH) {
            Ok(rows) => rows,
            Err(error) => {
                warn!(
                    target: "kian::dsh_channel",
                    channel = %inner.name,
                    error = %error,
                    "dsh audit: spool read failed"
                );
                if !sleep_or_shutdown(inner.config.poll_interval, &mut shutdown).await {
                    return;
                }
                continue;
            }
        };
        if rows.is_empty() {
            if !sleep_or_shutdown(inner.config.poll_interval, &mut shutdown).await {
                return;
            }
            continue;
        }
        let mut transient_failures = 0usize;
        for row in rows {
            if *shutdown.borrow() {
                return;
            }
            let request = SendRequest::new(
                row.client_id.clone(),
                row.conversation.clone(),
                row.text.clone(),
            );
            match inner
                .client
                .send(&request, inner.config.request_timeout)
                .await
            {
                Ok(sent) => {
                    backoff.reset();
                    match inner.spool.remove(&row.client_id) {
                        Ok(()) => {}
                        Err(error) => warn!(
                            target: "kian::dsh_channel",
                            channel = %inner.name,
                            client_id = %row.client_id,
                            error = %error,
                            "dsh audit: spool row removal failed after a queued send"
                        ),
                    }
                    debug!(
                        target: "kian::dsh_channel",
                        channel = %inner.name,
                        message_id = %sent.message_id,
                        deduplicated = sent.deduplicated,
                        "dsh: bridge queued a delivery"
                    );
                }
                Err(error) => {
                    let unauthorized = matches!(error, BridgeError::Unauthorized)
                        || matches!(
                            &error,
                            BridgeError::SendRejected { kind, .. } if kind == "unauthorized"
                        );
                    if unauthorized {
                        inner.set_paused(Some(error.to_string()));
                        warn!(
                            target: "kian::dsh_channel",
                            channel = %inner.name,
                            error = %error,
                            "dsh audit: bridge refused the token; outbound flushing paused, spool rows stay"
                        );
                        if !sleep_or_shutdown(PAUSED_RETRY_DELAY, &mut shutdown).await {
                            return;
                        }
                        continue 'flush;
                    }
                    let permanent = matches!(
                        &error,
                        BridgeError::SendRejected { kind, .. } if kind == "bad_request" || kind == "too_large"
                    );
                    if permanent {
                        match inner.spool.remove(&row.client_id) {
                            Ok(()) => {}
                            Err(remove_error) => warn!(
                                target: "kian::dsh_channel",
                                channel = %inner.name,
                                client_id = %row.client_id,
                                error = %remove_error,
                                "dsh audit: spool row removal failed after a permanent refusal"
                            ),
                        }
                        warn!(
                            target: "kian::dsh_channel",
                            channel = %inner.name,
                            client_id = %row.client_id,
                            error = %error,
                            "dsh audit: the bridge permanently refused a delivery; the spool row was dropped"
                        );
                        continue;
                    }
                    let attempts = row.attempts.saturating_add(1);
                    let next_attempt_ms =
                        now_ms().saturating_add(retry_delay(row.attempts).as_millis() as u64);
                    match inner.spool.record_failure(
                        &row.client_id,
                        attempts,
                        next_attempt_ms,
                        &error.to_string(),
                    ) {
                        Ok(()) => {}
                        Err(record_error) => warn!(
                            target: "kian::dsh_channel",
                            channel = %inner.name,
                            client_id = %row.client_id,
                            error = %record_error,
                            "dsh audit: spool failure recording failed"
                        ),
                    }
                    warn!(
                        target: "kian::dsh_channel",
                        channel = %inner.name,
                        client_id = %row.client_id,
                        attempts,
                        error = %error,
                        "dsh audit: delivery attempt failed; the spool row stays"
                    );
                    transient_failures += 1;
                }
            }
        }
        if transient_failures > 0 {
            let delay = backoff.next();
            debug!(
                target: "kian::dsh_channel",
                channel = %inner.name,
                failed = transient_failures,
                delay_ms = delay.as_millis() as u64,
                "dsh: a flush pass hit transient send failures; backing off before the next batch"
            );
            if !sleep_or_shutdown(delay, &mut shutdown).await {
                return;
            }
        }
    }
}

/// One delivery: validate, resolve the allowlisted conversation, shape the
/// text, insert into the spool, answer a receipt at the insert.
async fn send_delivery(inner: &Inner, out: &ChannelDelivery) -> Result<SendReceipt, ChannelError> {
    if out.channel != inner.name {
        return Err(ChannelError::DeliveryFailed(format!(
            "delivery for channel {} was routed to {} — refused",
            out.channel, inner.name
        )));
    }
    if out.attachment.is_some() {
        return Err(ChannelError::DeliveryFailed(
            "the dsh channel is text-only (supports_media is false); an attachment delivery is refused"
                .to_string(),
        ));
    }
    if let Some(key) = out.delivery_key.as_deref() {
        validate_delivery_key(key).map_err(ChannelError::DeliveryFailed)?;
    }
    let conversation = resolve_target(inner, &out.target)?;
    let text = extract_text(&out.content)?;
    if text.len() > inner.config.max_text_bytes {
        return Err(ChannelError::DeliveryFailed(format!(
            "dsh text is {} bytes, above max_text_bytes {}; the bridge ABI does not split one delivery",
            text.len(),
            inner.config.max_text_bytes
        )));
    }
    let client_id = match out.delivery_key.as_deref() {
        Some(key) => keyed_client_id(&inner.name, &conversation, key),
        None => uuid::Uuid::new_v4().to_string(),
    };
    let created_at_ms = now_ms();
    match inner
        .spool
        .insert(&client_id, &conversation, &text, created_at_ms)
    {
        Ok(()) => {}
        Err(SpoolError::Full(_)) => {
            return Err(ChannelError::Unavailable(format!(
                "dsh spool is full ({SPOOL_MAX_ROWS} pending deliveries); the bridge is not draining"
            )));
        }
        Err(error) => {
            return Err(ChannelError::Unavailable(format!(
                "dsh spool unavailable: {error}"
            )));
        }
    }
    Ok(SendReceipt {
        message_id: format!("dsh/{client_id}"),
        ts_ms: created_at_ms,
    })
}

/// Resolves the delivery target to a configured conversation (section 6.2).
/// The conversation is the recipient allowlist: anything else is refused.
fn resolve_target(inner: &Inner, target: &Value) -> Result<String, ChannelError> {
    let conversation = match target {
        Value::Null => {
            let mut conversations = inner.config.topics.keys();
            let only = conversations.next().cloned();
            if conversations.next().is_some() {
                return Err(ChannelError::DeliveryFailed(format!(
                    "target is required: the channel declares {} conversations; pass {{\"conversation\": \"<name>\"}}",
                    inner.config.topics.len()
                )));
            }
            match only {
                Some(conversation) => {
                    if !inner.default_target_audited.swap(true, Ordering::SeqCst) {
                        warn!(
                            target: "kian::dsh_channel",
                            channel = %inner.name,
                            conversation = %conversation,
                            "dsh audit: a delivery carried no target; the channel's only declared conversation is used"
                        );
                    }
                    conversation
                }
                None => {
                    return Err(ChannelError::DeliveryFailed(
                        "target is required: the channel declares no conversation".to_string(),
                    ));
                }
            }
        }
        Value::String(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(ChannelError::DeliveryFailed(
                    "dsh send target is an empty string — pass a conversation-name string or a {\"conversation\": \"<name>\"} object"
                        .to_string(),
                ));
            }
            match serde_json::from_str::<Value>(trimmed) {
                Ok(Value::String(name)) => name.trim().to_string(),
                Ok(Value::Object(object)) => conversation_from_object(&object)?,
                Ok(_) => {
                    return Err(ChannelError::DeliveryFailed(format!(
                        "dsh send target must carry a conversation name or object, got {trimmed}"
                    )));
                }
                Err(_) => trimmed.to_string(),
            }
        }
        Value::Object(object) => conversation_from_object(object)?,
        _ => {
            return Err(ChannelError::DeliveryFailed(format!(
                "dsh send target must carry a conversation name or object, got {target}"
            )));
        }
    };
    if !inner.config.topics.contains_key(&conversation) {
        return Err(ChannelError::DeliveryFailed(format!(
            "dsh send target conversation {conversation} is not in the channel's topics allowlist (a key of superagent.channels.<name>.dsh.topics) — refused"
        )));
    }
    Ok(conversation)
}

fn conversation_from_object(
    object: &serde_json::Map<String, Value>,
) -> Result<String, ChannelError> {
    match object.get("conversation").and_then(Value::as_str) {
        Some(conversation) if !conversation.trim().is_empty() => {
            Ok(conversation.trim().to_string())
        }
        _ => Err(ChannelError::DeliveryFailed(format!(
            "dsh send target object must carry a non-empty conversation field, got {}",
            Value::Object(object.clone())
        ))),
    }
}

/// Shapes the delivery content into the one text the bridge carries (section
/// 6.1): a raw string, a {"text": ...} object, or the structured Router triple
/// rendered with section labels. Anything else is refused before the spool.
fn extract_text(content: &Value) -> Result<String, ChannelError> {
    let text = match content {
        Value::String(text) => text.clone(),
        Value::Object(object) => {
            if let Some(text) = object.get("text").and_then(Value::as_str) {
                text.to_string()
            } else if let (Some(background), Some(changes), Some(verification)) = (
                structured_part(object, "background"),
                structured_part(object, "changes"),
                structured_part(object, "verification"),
            ) {
                format!(
                    "background: {background}\n\nchanges: {changes}\n\nverification: {verification}"
                )
            } else {
                return Err(ChannelError::DeliveryFailed(
                    "dsh content must be a string, a {\"text\": ...} object, or the structured {\"background\", \"changes\", \"verification\"} triple"
                        .to_string(),
                ));
            }
        }
        _ => {
            return Err(ChannelError::DeliveryFailed(
                "dsh content must be a string, a {\"text\": ...} object, or the structured {\"background\", \"changes\", \"verification\"} triple"
                    .to_string(),
            ));
        }
    };
    if text.trim().is_empty() {
        return Err(ChannelError::DeliveryFailed(
            "dsh content text is empty — refused before the spool".to_string(),
        ));
    }
    Ok(text)
}

fn structured_part<'a>(object: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    object
        .get(key)
        .and_then(Value::as_str)
        .filter(|part| !part.trim().is_empty())
}

/// The flusher's retry delay for the given number of prior attempts
/// (min(2 s * 2^attempts, 60 s)).
fn retry_delay(attempts: u32) -> Duration {
    RETRY_BASE_DELAY
        .saturating_mul(1u32 << attempts.min(6))
        .min(RETRY_MAX_DELAY)
}

/// Fans one event out to every live subscriber (bounded try_send; a full
/// queue drops that subscriber's copy with an audit line).
fn fan_out(inner: &Inner, event: ChannelEvent) {
    let mut subscribers = inner.subscribers.lock().expect("dsh channel lock");
    subscribers.retain(|tx| !tx.is_closed());
    for tx in subscribers.iter() {
        match tx.try_send(event.clone()) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                inner.dropped_full.fetch_add(1, Ordering::Relaxed);
                warn!(
                    target: "kian::dsh_channel",
                    channel = %inner.name,
                    event_id = %event.event_id,
                    "dsh audit: subscriber queue full, event copy dropped"
                );
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {}
        }
    }
}

/// Bounded insert-order dedupe over event ids.
struct SeenRing {
    order: VecDeque<String>,
    set: std::collections::BTreeSet<String>,
    capacity: usize,
}

impl SeenRing {
    fn new(capacity: usize) -> Self {
        Self {
            order: VecDeque::new(),
            set: std::collections::BTreeSet::new(),
            capacity: capacity.max(1),
        }
    }

    /// True iff the id was not seen before (and is now remembered).
    fn insert(&mut self, id: String) -> bool {
        if self.set.contains(&id) {
            return false;
        }
        if self.order.len() == self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.set.remove(&oldest);
        }
        self.order.push_back(id.clone());
        self.set.insert(id)
    }
}

/// Exponential backoff with a cap and a reset on success.
struct Backoff {
    start: Duration,
    current: Duration,
    cap: Duration,
}

impl Backoff {
    fn new(start: Duration, cap: Duration) -> Self {
        Self {
            start,
            current: start,
            cap,
        }
    }

    fn next(&mut self) -> Duration {
        let now = self.current;
        self.current = self
            .current
            .saturating_mul(2)
            .min(self.cap)
            .max(Duration::from_millis(1));
        now
    }

    fn reset(&mut self) {
        self.current = self.start;
    }
}

/// Sleeps, or returns false the moment shutdown is signalled.
async fn sleep_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        biased;
        _ = shutdown.changed() => false,
        _ = tokio::time::sleep(duration) => true,
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn is_http_base(url: &str) -> bool {
    let Some(rest) = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
    else {
        return false;
    };
    let host = rest.split('/').next().unwrap_or_default();
    !host.trim().is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(topics: &[(&str, &str)]) -> DshConfig {
        let state_dir =
            std::env::temp_dir().join(format!("kian-dsh-channel-{}", uuid::Uuid::new_v4()));
        DshConfig::new(
            "http://127.0.0.1:7421",
            "token",
            topics
                .iter()
                .map(|(conversation, topic)| ((*conversation).to_string(), (*topic).to_string()))
                .collect(),
            state_dir,
        )
    }

    #[test]
    fn a_valid_config_derives_the_poll_deadline() {
        let validated = config(&[("main", "dsh")]).validate().expect("valid");
        assert_eq!(
            validated.poll_deadline,
            validated.poll_timeout + POLL_DEADLINE_GRACE
        );
    }

    #[test]
    fn a_missing_topic_table_refuses() {
        assert_eq!(config(&[]).validate(), Err(DshError::NoTopics));
    }

    #[test]
    fn a_bad_bridge_url_refuses() {
        let mut bad = config(&[("main", "dsh")]);
        bad.bridge_url = "ftp://example".to_string();
        assert_eq!(
            bad.validate(),
            Err(DshError::BadBridgeUrl("ftp://example".to_string()))
        );
    }

    #[test]
    fn an_empty_token_refuses() {
        let mut bad = config(&[("main", "dsh")]);
        bad.token = "   ".to_string();
        assert_eq!(bad.validate(), Err(DshError::EmptyToken));
    }

    #[test]
    fn the_update_mapping_carries_the_reply_target() {
        let topics = BTreeMap::from([("main".to_string(), "dsh".to_string())]);
        let update = Update {
            seq: 7,
            event_id: "evt-1".to_string(),
            conversation: "main".to_string(),
            text: "hello".to_string(),
            created_at_ms: 1_700_000_000_000,
        };
        let Mapping::Event(event) = map_update("dsh-main", &topics, &update) else {
            panic!("expected an event");
        };
        assert_eq!(event.channel, "dsh-main");
        assert_eq!(event.event_id, "evt-1");
        assert_eq!(event.topic.as_deref(), Some("dsh"));
        assert_eq!(event.ts_ms, 1_700_000_000_000);
        assert_eq!(
            event.payload["reply_target"],
            json!({"conversation": "main"})
        );
    }

    #[test]
    fn the_receive_rules_drop_honestly() {
        let topics = BTreeMap::from([("main".to_string(), "dsh".to_string())]);
        let mut update = Update {
            seq: 1,
            event_id: "evt-1".to_string(),
            conversation: "main".to_string(),
            text: "hello".to_string(),
            created_at_ms: 1,
        };
        update.conversation = "other".to_string();
        assert_eq!(
            map_update("dsh-main", &topics, &update),
            Mapping::Drop(DshDrop::UnknownConversation)
        );
        update.conversation = "main".to_string();
        update.event_id = " ".to_string();
        assert_eq!(
            map_update("dsh-main", &topics, &update),
            Mapping::Drop(DshDrop::NoEventId)
        );
        update.event_id = "evt-1".to_string();
        update.text = "\n".to_string();
        assert_eq!(
            map_update("dsh-main", &topics, &update),
            Mapping::Drop(DshDrop::EmptyText)
        );
    }

    #[test]
    fn the_structured_content_renders_with_labels() {
        let text = extract_text(&json!({
            "background": "why",
            "changes": "what",
            "verification": "how",
        }))
        .expect("structured content renders");
        assert_eq!(
            text,
            "background: why\n\nchanges: what\n\nverification: how"
        );
    }

    #[test]
    fn an_unknown_content_shape_is_refused() {
        let refused = extract_text(&json!({"payload": 1})).expect_err("refused");
        assert!(matches!(refused, ChannelError::DeliveryFailed(_)));
    }

    #[test]
    fn the_retry_delay_is_bounded() {
        assert_eq!(retry_delay(0), Duration::from_secs(2));
        assert_eq!(retry_delay(1), Duration::from_secs(4));
        assert_eq!(retry_delay(5), RETRY_MAX_DELAY);
        assert_eq!(retry_delay(u32::MAX), RETRY_MAX_DELAY);
    }
}
