use std::collections::BTreeMap;

use aes_gcm::{aead::Aead, AeadCore, Aes256Gcm, KeyInit, Nonce};
use anyhow::{anyhow, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use rand_core::OsRng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use x25519_dalek::{EphemeralSecret, PublicKey, SharedSecret};
use zeroize::Zeroizing;

use crate::{
    keys::{decode, verifying_key},
    wire_json, KeyFile,
};

pub const CHUNK_SIZE: usize = 1024;

/// SHA-256 over the full cleartext file, encoded with padded Base64.
pub fn compute_hash(data: &[u8]) -> String {
    STANDARD.encode(Sha256::digest(data))
}

/// Muninn's location identifier uses the first eight SHA-256 bytes of the
/// serialized envelope. Use the original bytes when validating a stored copy.
pub fn registered_hash(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))[..16].to_owned()
}

// Struct declaration order is also the on-disk and registration byte order.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Envelope {
    pub message_id: String,
    pub sender_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub recipient_id: String,
    pub total_chunks: usize,
    pub chunk_index: usize,
    pub ciphertext: String,
    pub nonce: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ephemeral_key: String,
    pub signature: String,
}

impl Envelope {
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        wire_json(self)
    }

    pub fn from_bytes(raw: &[u8]) -> Result<Self> {
        let envelope: Self = serde_json::from_slice(raw)?;
        envelope.check_fields()?;
        Ok(envelope)
    }

    fn check_fields(&self) -> Result<()> {
        ensure!(
            !self.message_id.is_empty() && !self.sender_id.is_empty(),
            "missing chunk identity"
        );
        ensure!(self.chunk_index < self.total_chunks, "invalid chunk index");
        ensure!(
            self.ciphertext.len() <= (CHUNK_SIZE + 16).div_ceil(3) * 4,
            "oversized chunk"
        );
        ensure!(
            self.nonce.len() == 16 && self.signature.len() == 88,
            "invalid nonce or signature size"
        );
        Ok(())
    }

    // The signed map contains string values, including decimal chunk
    // numbers. The signature itself is never in that map.
    fn signed_bytes(&self) -> Result<Vec<u8>> {
        let index = self.chunk_index.to_string();
        let count = self.total_chunks.to_string();
        let mut fields = BTreeMap::from([
            ("message_id", self.message_id.as_str()),
            ("sender_id", &self.sender_id),
            ("chunk_index", &index),
            ("total_chunks", &count),
            ("ciphertext", &self.ciphertext),
            ("nonce", &self.nonce),
        ]);
        if !self.ephemeral_key.is_empty() {
            fields.insert("ephemeral_key", &self.ephemeral_key);
        }
        if !self.recipient_id.is_empty() {
            fields.insert("recipient_id", &self.recipient_id);
        }
        wire_json(&fields)
    }

    fn verify_with(&self, key: &VerifyingKey) -> Result<()> {
        self.check_fields()?;
        let sig = Signature::from_bytes(&decode(&self.signature)?);
        key.verify_strict(&self.signed_bytes()?, &sig)
            .context("invalid envelope signature")
    }

    pub fn verify(&self, sender_sign_public: &str) -> Result<()> {
        self.verify_with(&verifying_key(sender_sign_public)?)
    }

    /// Returns the hash and signature fields of a Muninn chunk registration.
    pub fn registration(&self, sender: &KeyFile) -> Result<(String, String)> {
        let hash = registered_hash(&self.to_bytes()?);
        let prefix = format!(
            "muninn/expected/v1\n{}\n{}\n{hash}",
            self.message_id, self.chunk_index
        );
        Ok((hash, sender.sign(prefix.as_bytes())?))
    }
}

fn message_cipher(secret: SharedSecret) -> Result<Aes256Gcm> {
    ensure!(secret.was_contributory(), "invalid X25519 public key");
    let key = Zeroizing::new(<[u8; 32]>::from(Sha256::digest(secret.as_bytes())));
    Ok(Aes256Gcm::new((&*key).into()))
}

/// A message uses one ephemeral public key across all its chunks. An
/// attachment uses a fresh file key carried in the encrypted message.
pub(crate) struct Encoder<'a> {
    sender_id: &'a str,
    recipient_id: &'a str,
    message_id: &'a str,
    total_chunks: usize,
    ephemeral_key: String,
    cipher: Aes256Gcm,
    signing: SigningKey,
}

impl<'a> Encoder<'a> {
    pub fn message(
        sender: &KeyFile,
        sender_id: &'a str,
        recipient_id: &'a str,
        recipient_enc_public: &str,
        message_id: &'a str,
        total_chunks: usize,
    ) -> Result<Self> {
        let secret = EphemeralSecret::random_from_rng(OsRng);
        let ephemeral_key = STANDARD.encode(PublicKey::from(&secret).as_bytes());
        let target = PublicKey::from(decode::<32>(recipient_enc_public)?);
        let cipher = message_cipher(secret.diffie_hellman(&target))?;
        Ok(Self {
            sender_id,
            recipient_id,
            message_id,
            total_chunks,
            ephemeral_key,
            cipher,
            signing: sender.signing_key()?,
        })
    }

    pub fn file(
        sender: &KeyFile,
        sender_id: &'a str,
        file_id: &'a str,
        file_key: &[u8; 32],
        total_chunks: usize,
    ) -> Result<Self> {
        Ok(Self {
            sender_id,
            recipient_id: "",
            message_id: file_id,
            total_chunks,
            ephemeral_key: String::new(),
            cipher: Aes256Gcm::new(file_key.into()),
            signing: sender.signing_key()?,
        })
    }

    pub fn seal(&self, index: usize, bytes: &[u8]) -> Result<Envelope> {
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let encrypted = self
            .cipher
            .encrypt(&nonce, bytes)
            .map_err(|_| anyhow!("failed to encrypt chunk"))?;
        let mut envelope = Envelope {
            message_id: self.message_id.to_owned(),
            sender_id: self.sender_id.to_owned(),
            recipient_id: self.recipient_id.to_owned(),
            chunk_index: index,
            total_chunks: self.total_chunks,
            ciphertext: STANDARD.encode(encrypted),
            nonce: STANDARD.encode(nonce),
            ephemeral_key: self.ephemeral_key.clone(),
            signature: String::new(),
        };
        envelope.signature =
            STANDARD.encode(self.signing.sign(&envelope.signed_bytes()?).to_bytes());
        Ok(envelope)
    }
}

pub(crate) enum Recipient<'a> {
    Message(&'a KeyFile),
    File(&'a str),
}

pub(crate) fn assemble(
    recipient: Recipient<'_>,
    sender_sign_public: &str,
    chunks: &[Envelope],
) -> Result<Vec<u8>> {
    let first = chunks.first().context("missing chunks")?;
    ensure!(chunks.len() == first.total_chunks, "incomplete chunk set");
    // Reserve by the actual set size, never by an untrusted total_chunks.
    let mut ordered: Vec<_> = chunks.iter().collect();
    ordered.sort_unstable_by_key(|env| env.chunk_index);
    let signer = verifying_key(sender_sign_public)?;
    for (i, env) in ordered.iter().enumerate() {
        ensure!(
            env.chunk_index == i
                && env.total_chunks == chunks.len()
                && env.message_id == first.message_id
                && env.sender_id == first.sender_id
                && env.recipient_id == first.recipient_id
                && env.ephemeral_key == first.ephemeral_key,
            "inconsistent chunk set"
        );
        env.verify_with(&signer)?;
    }
    let cipher = match recipient {
        Recipient::Message(keys) => {
            let ephemeral = PublicKey::from(decode::<32>(&first.ephemeral_key)?);
            message_cipher(keys.encryption_key()?.diffie_hellman(&ephemeral))?
        }
        Recipient::File(key) => {
            ensure!(
                first.ephemeral_key.is_empty() && first.recipient_id.is_empty(),
                "expected file chunks"
            );
            let key = Zeroizing::new(decode::<32>(key)?);
            Aes256Gcm::new((&*key).into())
        }
    };
    let mut output = Vec::with_capacity(CHUNK_SIZE * ordered.len());
    for env in ordered {
        let nonce = Nonce::from(decode::<12>(&env.nonce)?);
        let encrypted = STANDARD.decode(&env.ciphertext)?;
        let clear = cipher
            .decrypt(&nonce, encrypted.as_slice())
            .map_err(|_| anyhow!("failed to decrypt chunk"))?;
        ensure!(
            clear.len() <= CHUNK_SIZE
                && (clear.len() == CHUNK_SIZE || env.chunk_index + 1 == chunks.len()),
            "invalid plaintext chunk length"
        );
        output.extend(clear);
    }
    Ok(output)
}
