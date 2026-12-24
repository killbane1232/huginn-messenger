//! Huginn v1 account, message, attachment and Muninn wire formats.
//!
//! The sender's signing public key must come from the trusted account record.
//! It is deliberately separate from the device ID carried in a chunk.

#![forbid(unsafe_code)]

mod chunk;
mod keys;
mod message;

use anyhow::Result;
use serde::Serialize;

pub use chunk::{compute_hash, registered_hash, Envelope, CHUNK_SIZE};
pub use keys::{verify, KeyFile};
pub use message::{
    decrypt_file, decrypt_message, encrypt_file, encrypt_file_reader, encrypt_message,
};

/// Compact protocol JSON with HTML and line-separator escaping.
/// Signed structures preserve declaration order. String-keyed maps must be
/// sorted lexicographically by the caller (see Envelope::signed_bytes).
pub fn wire_json<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let encoded = serde_json::to_string(value)?;
    if !encoded.contains(['<', '>', '&', '\u{2028}', '\u{2029}']) {
        return Ok(encoded.into_bytes());
    }
    let mut result = String::with_capacity(encoded.len());
    for c in encoded.chars() {
        match c {
            '<' => result.push_str("\\u003c"),
            '>' => result.push_str("\\u003e"),
            '&' => result.push_str("\\u0026"),
            '\u{2028}' => result.push_str("\\u2028"),
            '\u{2029}' => result.push_str("\\u2029"),
            _ => result.push(c),
        }
    }
    Ok(result.into_bytes())
}
