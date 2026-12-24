use std::io::Read;

use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{DateTime, Utc};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    chunk::{assemble, Encoder, Recipient},
    compute_hash,
    keys::decode,
    wire_json, Envelope, KeyFile, CHUNK_SIZE,
};

// Allow-list transmitted fields in both directions. In particular, remote
// messages cannot provide a local file_path, delivery status or author_key.
#[derive(Serialize, Deserialize)]
struct Payload {
    #[serde(default, skip_serializing_if = "is_zero")]
    revision: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    revision_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    edited_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    edit: Option<Edit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reply_markup: Option<Markup>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reply_parameters: Option<Reply>,
    #[serde(skip_serializing_if = "Option::is_none")]
    callback_query: Option<Callback>,
    #[serde(default)]
    text: String,
    #[serde(default = "Utc::now")]
    timestamp: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    files: Vec<FileMeta>,
}

#[derive(Serialize, Deserialize)]
struct Edit {
    message_id: String,
    revision: i64,
    revision_id: String,
    edited_at: DateTime<Utc>,
    text: String,
    reply_markup: Option<Markup>,
}

#[derive(Serialize, Deserialize)]
struct Markup {
    inline_keyboard: Vec<Vec<Button>>,
}

#[derive(Serialize, Deserialize)]
struct Button {
    text: String,
    callback_data: String,
}

#[derive(Serialize, Deserialize)]
struct Reply {
    message_id: String,
}

#[derive(Serialize, Deserialize)]
struct Callback {
    id: String,
    data: String,
    button_text: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    message_revision: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    message_revision_id: String,
}

#[derive(Serialize, Deserialize)]
struct FileMeta {
    file_id: String,
    file_hash: String,
    decryption_key: String,
    total_chunks: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    filename: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    source_peer_id: String,
}

fn is_zero(x: &i64) -> bool {
    *x == 0
}

fn basename(name: &str) -> &str {
    let last = name.rsplit(['/', '\\']).next().unwrap_or_default();
    if matches!(last, "." | "..") || last.chars().any(char::is_control) {
        ""
    } else {
        last
    }
}

impl FileMeta {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.file_id.is_empty() && self.total_chunks > 0,
            "missing file identity"
        );
        decode::<32>(&self.file_hash)?;
        let _key = Zeroizing::new(decode::<32>(&self.decryption_key)?);
        Ok(())
    }
}

impl Payload {
    fn parse(value: &Value, message_id: &str) -> Result<Self> {
        let mut payload = Payload::deserialize(value)?;
        ensure!(!message_id.is_empty(), "missing message ID");
        if let Some(reply) = &payload.reply_parameters {
            ensure!(!reply.message_id.trim().is_empty(), "empty reply target");
        }
        let mut keyboards = [payload.reply_markup.as_ref(), None];
        if let Some(edit) = &payload.edit {
            ensure!(
                !edit.message_id.is_empty() && edit.revision > 0 && edit.revision_id == message_id,
                "invalid edit identity"
            );
            keyboards[1] = edit.reply_markup.as_ref();
        }
        for markup in keyboards.into_iter().flatten() {
            for row in &markup.inline_keyboard {
                ensure!(!row.is_empty(), "empty keyboard row");
                for button in row {
                    ensure!(
                        !button.text.trim().is_empty()
                            && (1..=64).contains(&button.callback_data.len()),
                        "invalid inline keyboard button"
                    );
                }
            }
        }
        for file in &mut payload.files {
            file.validate()?;
            file.filename = basename(&file.filename).to_owned();
        }
        Ok(payload)
    }
}

/// Convert the local JSON message to the encrypted v1 payload. The supplied
/// recipient_id is an RNS device ID or group UUID. It can be empty for an
/// offline contact whose account public key is already stored locally.
pub fn encrypt_message(
    keys: &KeyFile,
    sender_id: &str,
    recipient_id: &str,
    recipient_enc_public: &str,
    message: &Value,
) -> Result<Vec<Envelope>> {
    ensure!(!sender_id.is_empty(), "missing sender ID");
    let id = message["msg_id"].as_str().context("missing message ID")?;
    let payload = Payload::parse(message, id)?;
    let encoded = Zeroizing::new(wire_json(&payload)?);
    let encoder = Encoder::message(
        keys,
        sender_id,
        recipient_id,
        recipient_enc_public,
        id,
        encoded.len().div_ceil(CHUNK_SIZE),
    )?;
    encoded
        .chunks(CHUNK_SIZE)
        .enumerate()
        .map(|(i, bytes)| encoder.seal(i, bytes))
        .collect()
}

/// Return the verified payload with its signed msg_id. The caller must add
/// from, author_key and chat_id from trusted account records. Handle the
/// reserved group invitation text before persisting or displaying messages.
pub fn decrypt_message(
    keys: &KeyFile,
    sender_sign_public: &str,
    chunks: &[Envelope],
) -> Result<Value> {
    let plaintext = Zeroizing::new(assemble(
        Recipient::Message(keys),
        sender_sign_public,
        chunks,
    )?);
    let id = &chunks[0].message_id;
    // Pre-JSON clients sent plain UTF-8. Never fall back for a malformed
    // object, which could contain private attachment metadata.
    let raw = match serde_json::from_slice::<Value>(&plaintext) {
        Ok(value) if value.is_object() => value,
        _ => {
            let text = std::str::from_utf8(&plaintext)?;
            ensure!(
                !text.trim_start().starts_with('{'),
                "invalid message payload"
            );
            json!({"text": text})
        }
    };
    let mut result = serde_json::to_value(Payload::parse(&raw, id)?)?;
    result["msg_id"] = Value::String(id.clone());
    Ok(result)
}

/// Produce the metadata for an attachment and the complete signed chunk set.
pub fn encrypt_file(
    keys: &KeyFile,
    sender_id: &str,
    filename: &str,
    data: &[u8],
) -> Result<(Value, Vec<Envelope>)> {
    let mut chunks = Vec::with_capacity(data.len().div_ceil(CHUNK_SIZE).max(1));
    let meta = encrypt_file_reader(keys, sender_id, filename, data, data.len(), |chunk| {
        chunks.push(chunk);
        Ok(())
    })?;
    Ok((meta, chunks))
}

/// Read one chunk at a time, retaining no plaintext copy of the full file.
/// The declared length determines the signed chunk count. Commit emitted
/// chunks only after this returns successfully (e.g. in a DB transaction).
pub fn encrypt_file_reader(
    keys: &KeyFile,
    sender_id: &str,
    filename: &str,
    mut reader: impl Read,
    len: usize,
    mut emit: impl FnMut(Envelope) -> Result<()>,
) -> Result<Value> {
    ensure!(!sender_id.is_empty(), "missing sender ID");
    let id = Uuid::new_v4().to_string();
    let mut key = Zeroizing::new([0u8; 32]);
    OsRng
        .try_fill_bytes(&mut *key)
        .map_err(|_| anyhow::anyhow!("file key generation failed"))?;
    let total = len.div_ceil(CHUNK_SIZE).max(1);
    let encoder = Encoder::file(keys, sender_id, &id, &key, total)?;
    let mut buf = Zeroizing::new([0u8; CHUNK_SIZE]);
    let mut hash = Sha256::new();
    for index in 0..total {
        let size = (len - index * CHUNK_SIZE).min(CHUNK_SIZE);
        reader.read_exact(&mut buf[..size])?;
        hash.update(&buf[..size]);
        emit(encoder.seal(index, &buf[..size])?)?;
    }
    ensure!(
        reader.read(&mut buf[..1])? == 0,
        "attachment length changed"
    );
    Ok(serde_json::to_value(FileMeta {
        file_id: id,
        file_hash: STANDARD.encode(hash.finalize()),
        decryption_key: STANDARD.encode(key.as_slice()),
        total_chunks: total,
        filename: basename(filename).to_owned(),
        source_peer_id: String::new(),
    })?)
}

/// Accept only complete signed files matching the encrypted message metadata.
pub fn decrypt_file(
    sender_sign_public: &str,
    meta: &Value,
    chunks: &[Envelope],
) -> Result<Vec<u8>> {
    let meta = FileMeta::deserialize(meta)?;
    meta.validate()?;
    ensure!(
        chunks.len() == meta.total_chunks && chunks[0].message_id == meta.file_id,
        "attachment metadata mismatch"
    );
    let data = assemble(
        Recipient::File(&meta.decryption_key),
        sender_sign_public,
        chunks,
    )?;
    ensure!(
        compute_hash(&data) == meta.file_hash,
        "attachment hash mismatch"
    );
    Ok(data)
}
