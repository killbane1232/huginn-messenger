use std::fmt;

use anyhow::{anyhow, ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use rand_core::OsRng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

use crate::wire_json;

/// On-disk account and group keys. `sign_private` is the 64-byte
/// Ed25519 keypair encoded with padded Base64, including its public key.
/// Call `validate` after direct deserialization or use `KeyFile::parse`.
#[derive(Clone, Serialize, Deserialize)]
pub struct KeyFile {
    pub sign_public: String,
    pub sign_private: String,
    pub enc_private: String,
    pub enc_public: String,
}

impl fmt::Debug for KeyFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyFile").finish_non_exhaustive()
    }
}

pub(crate) fn decode<const N: usize>(value: &str) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    let len = STANDARD
        .decode_slice(value, &mut bytes)
        .map_err(|_| anyhow!("invalid base64 or length"))?;
    ensure!(len == N, "expected {N} bytes");
    Ok(bytes)
}

impl KeyFile {
    pub fn generate() -> Self {
        let signing = SigningKey::generate(&mut OsRng);
        let encryption = StaticSecret::random_from_rng(OsRng);
        let keypair = Zeroizing::new(signing.to_keypair_bytes());
        Self {
            sign_public: STANDARD.encode(signing.verifying_key().as_bytes()),
            sign_private: STANDARD.encode(keypair.as_slice()),
            enc_private: STANDARD.encode(encryption.as_bytes()),
            enc_public: STANDARD.encode(PublicKey::from(&encryption).as_bytes()),
        }
    }

    pub fn parse(json: &str) -> Result<Self> {
        let keys: Self = serde_json::from_str(json)?;
        keys.validate()?;
        Ok(keys)
    }

    pub fn validate(&self) -> Result<()> {
        self.signing_key()?;
        self.encryption_key()?;
        Ok(())
    }

    pub(crate) fn signing_key(&self) -> Result<SigningKey> {
        let bytes = Zeroizing::new(decode(&self.sign_private)?);
        let signing = SigningKey::from_keypair_bytes(&bytes)?;
        ensure!(
            signing.verifying_key().to_bytes() == decode(&self.sign_public)?,
            "inconsistent signing keys"
        );
        Ok(signing)
    }

    pub(crate) fn encryption_key(&self) -> Result<StaticSecret> {
        let secret = StaticSecret::from(decode::<32>(&self.enc_private)?);
        ensure!(
            PublicKey::from(&secret).to_bytes() == decode(&self.enc_public)?,
            "inconsistent encryption keys"
        );
        Ok(secret)
    }

    pub fn account_key(&self, login: &str) -> String {
        format!("{login}:{}", self.sign_public)
    }

    pub fn sign(&self, data: &[u8]) -> Result<String> {
        Ok(STANDARD.encode(self.signing_key()?.sign(data).to_bytes()))
    }

    /// The binding covers the exact registration request without rns_binding.
    /// Muninn re-encodes the request in its own struct order before verifying.
    pub fn registration(
        &self,
        id: &str,
        login: &str,
        peer_flag: &str,
        servers: &[String],
        fake: bool,
    ) -> Result<Value> {
        #[derive(Serialize)]
        struct Registration<'a> {
            #[serde(skip_serializing_if = "<[String]>::is_empty")]
            muninn_servers: &'a [String],
            id: &'a str,
            login: &'a str,
            encryption_key: &'a str,
            signature_key: &'a str,
            ttl_seconds: u32,
            #[serde(skip_serializing_if = "str::is_empty")]
            peer_flag: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            fake: Option<bool>,
        }
        let request = Registration {
            muninn_servers: servers,
            id,
            login,
            encryption_key: &self.enc_public,
            signature_key: &self.sign_public,
            ttl_seconds: if fake { 86_400 } else { 120 },
            peer_flag,
            fake: fake.then_some(true),
        };
        let mut bytes = b"huginn/rns-registration/v1\n".to_vec();
        bytes.extend(wire_json(&request)?);
        let mut signed = serde_json::to_value(request)?;
        signed["rns_binding"] = self.sign(&bytes)?.into();
        Ok(signed)
    }

    pub fn inbox_recipient(&self, device_id: &str, recipient_key: &str) -> Result<Value> {
        let data = format!("huginn/inbox/v1\n{device_id}\n{recipient_key}");
        Ok(json!({"key": recipient_key, "proof": self.sign(data.as_bytes())?}))
    }

    pub fn read_receipt(&self, recipient_key: &str, file_id: &str) -> Result<Value> {
        let data = format!("muninn/read/v1\n{file_id}");
        Ok(json!({
            "recipient_id": recipient_key,
            "file_id": file_id,
            "signature": self.sign(data.as_bytes())?,
        }))
    }
}

pub(crate) fn verifying_key(public: &str) -> Result<VerifyingKey> {
    Ok(VerifyingKey::from_bytes(&decode(public)?)?)
}

pub fn verify(sign_public: &str, data: &[u8], signature: &str) -> Result<()> {
    let signature = Signature::from_bytes(&decode(signature)?);
    verifying_key(sign_public)?.verify_strict(data, &signature)?;
    Ok(())
}
