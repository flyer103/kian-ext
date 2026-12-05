//! Delivery keys (CHANNEL-DSH §6.3; ADR-133 D4).
//!
//! Idempotency is keyed, never content-derived: a kernel `delivery_key`
//! becomes a deterministic `client_id`, and a bare Router reply gets a
//! minted UUID at spool insert. Two deliberately identical replies are two
//! deliveries.

use sha2::{Digest, Sha256};

use crate::DELIVERY_KEY_MAX_BYTES;

/// Validates a kernel-supplied `delivery_key` before it becomes a
/// `client_id` (the same bounded-string discipline as the iMessage
/// channel).
pub fn validate_delivery_key(key: &str) -> Result<(), String> {
    if key.trim().is_empty() {
        return Err("delivery_key must not be empty".to_string());
    }
    if key.len() > DELIVERY_KEY_MAX_BYTES {
        return Err(format!(
            "delivery_key is {} bytes; the channel accepts at most {DELIVERY_KEY_MAX_BYTES} bytes",
            key.len()
        ));
    }
    Ok(())
}

/// The deterministic `client_id` for a keyed delivery:
/// `key:` + SHA-256(channel, conversation, key) as lowercase hex, with a
/// NUL field separator so no two tuples collide.
#[must_use]
pub fn keyed_client_id(channel: &str, conversation: &str, key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(channel.as_bytes());
    hasher.update([0u8]);
    hasher.update(conversation.as_bytes());
    hasher.update([0u8]);
    hasher.update(key.as_bytes());
    format!("key:{}", hex(&hasher.finalize()))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}
