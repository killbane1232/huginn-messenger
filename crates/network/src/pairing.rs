//! An explicit, short-lived, single-use offer for an authenticated RNS link.
//! Neither endpoint replaces an existing profile or deletes any registration.
use crate::{
    directory::{peer_key, split_key, string},
    rns, Network, Runtime,
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use huginn_core::Core;
use huginn_wire::{verify, KeyFile};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::{
    mpsc::{sync_channel, Receiver, SyncSender},
    Mutex,
};
use std::time::{Duration, Instant};
use uuid::Uuid;

const WINDOW: Duration = Duration::from_secs(120);
const PART_SIZE: usize = 32 * 1024;
const MAX_PARTS: usize = 4096;

#[derive(Default)]
pub(super) struct Pairing {
    offer: Mutex<Option<(Instant, String)>>,
    incoming: Mutex<Option<(String, SyncSender<Value>)>>,
}

impl Pairing {
    pub fn close(&self) {
        self.offer.lock().unwrap().take();
        self.incoming.lock().unwrap().take();
    }
    pub fn accept(&self, from: &str, frame: Value) {
        if let Some((source, tx)) = self.incoming.lock().unwrap().as_ref() {
            if source == from {
                let _ = tx.try_send(frame);
            }
        }
    }
    // A valid historical account signature alone must not release a profile.
    fn consume(&self, code: &str) -> bool {
        let mut pending = self.offer.lock().unwrap();
        if pending.as_ref().is_some_and(|(issued, digest)| {
            issued.elapsed() < WINDOW && *digest == Core::snapshot_hash(code.as_bytes())
        }) {
            pending.take();
            true
        } else {
            false
        }
    }
}

/// Sensitive transfer, intentionally opaque and non-serializable. Select a
/// separate RNS configuration directory when activating this new device.
pub struct TransferredProfile {
    account: String,
    keys: KeyFile,
    snapshot: Vec<u8>,
}
impl TransferredProfile {
    pub fn account(&self) -> &str {
        &self.account
    }

    /// Apply to a fresh, private file in the same directory and publish it
    /// only after import, close, reopen and identity verification succeed.
    pub fn apply_to_new(self, path: impl AsRef<Path>) -> Result<Core> {
        let path = path.as_ref();
        ensure!(!path.try_exists()?, "Profile already exists");
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(parent)?;
        let tmp = tempfile::NamedTempFile::new_in(parent)?;
        let (login, _) = split_key(&self.account)?;
        let mut imported = Core::open(tmp.path(), login)?;
        imported.import_profile(&self.account, self.keys, &self.snapshot)?;
        drop(imported);
        ensure!(
            Core::open(tmp.path(), login)?.me()?["peer_key"] == self.account,
            "Incorrect transferred account"
        );
        tmp.as_file().sync_all()?;
        tmp.persist_noclobber(path)?;
        Core::open(path, login)
    }
}

impl Network {
    /// Display only to the local user. A new code invalidates any previous
    /// offer. The code grants access to the profile for two minutes.
    pub fn pairing_code(&self) -> Result<String> {
        let rt = &self.runtime;
        ensure!(!rt.stopped(), "Network stopped");
        let mut nonce = [0u8; 32];
        nonce[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        nonce[16..].copy_from_slice(Uuid::new_v4().as_bytes());
        let signed = rt.core.keys()?.sign(&nonce)?;
        let code = format!("{}:{}.{}", rt.node.address, STANDARD.encode(nonce), signed);
        *rt.pairing.offer.lock().unwrap() =
            Some((Instant::now(), Core::snapshot_hash(code.as_bytes())));
        Ok(code)
    }
    pub fn cancel_pairing(&self) {
        self.runtime.pairing.close()
    }

    /// Must run on a worker. The caller chooses a new profile directory only
    /// after a complete, verified transfer has been received.
    pub fn request_profile(&self, code: &str) -> Result<TransferredProfile> {
        let rt = &self.runtime;
        ensure!(!rt.stopped(), "Network stopped");
        let code = code.trim();
        ensure!(code.len() < 256, "Invalid pairing code");
        let (address, signed) = code.split_once(':').context("Invalid pairing code")?;
        let source = rns::address(address)?;
        ensure!(source != rt.node.address, "Use a different device");
        let (challenge, signature) = signed.split_once('.').context("Invalid pairing code")?;
        let bytes = STANDARD.decode(challenge)?;
        ensure!(
            bytes.len() == 32 && STANDARD.decode(signature)?.len() == 64,
            "Invalid pairing code"
        );
        let peer = rt.get(&format!("/api/v1/peers/{source}"))?;
        ensure!(peer["id"] == source, "Wrong source");
        let account = peer_key(&peer)?;
        verify(string(&peer, "signature_key")?, &bytes, signature)?;
        let (tx, rx) = sync_channel(16);
        {
            let mut active = rt.pairing.incoming.lock().unwrap();
            ensure!(active.is_none(), "Transfer already active");
            *active = Some((source.clone(), tx));
        }
        let result = rt
            .peer_request(
                &source,
                "relogin_request",
                &json!({"signature":code}),
                30_000,
            )
            .and_then(|_| receive_profile(rx, &account, string(&peer, "encryption_key")?));
        rt.pairing.incoming.lock().unwrap().take();
        result
    }
}
fn receive_profile(rx: Receiver<Value>, account: &str, public: &str) -> Result<TransferredProfile> {
    let deadline = Instant::now() + WINDOW;
    let next = || {
        rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .context("Profile transfer interrupted")
    };
    let header = next()?;
    ensure!(
        header["type"] == "relogin_response",
        "Expected account response"
    );
    let manifest = &header["data"];
    ensure!(
        manifest["error"].is_null() || manifest["error"] == "",
        "Pairing declined or expired"
    );
    let keys = KeyFile::parse(string(manifest, "keys_data")?)?;
    ensure!(
        keys.sign_public == split_key(account)?.1 && keys.enc_public == public,
        "Unexpected transferred keys"
    );
    let transfer = string(manifest, "transfer_id")?;
    let count = manifest["chunk_count"]
        .as_u64()
        .context("Missing profile chunks")? as usize;
    ensure!(
        (1..=MAX_PARTS).contains(&count),
        "Invalid profile chunk count"
    );
    let mut snapshot = Vec::new();
    for index in 0..count {
        let frame = next()?;
        let part = &frame["data"];
        ensure!(
            frame["type"] == "relogin_chunk"
                && part["transfer_id"] == transfer
                && part["index"] == index,
            "Unexpected transfer chunk"
        );
        let raw = STANDARD.decode(string(part, "data")?)?;
        ensure!(
            !raw.is_empty() && raw.len() <= PART_SIZE,
            "Invalid transfer chunk"
        );
        snapshot.extend_from_slice(&raw);
    }
    ensure!(
        Core::snapshot_hash(&snapshot) == string(manifest, "sha256")?,
        "Incomplete profile"
    );
    Ok(TransferredProfile {
        account: account.to_owned(),
        keys,
        snapshot,
    })
}

impl Runtime {
    pub fn send_profile(&self, peer: &str, data: &Value) -> Result<()> {
        let signature = string(data, "signature")?;
        if signature.len() > 256 || !self.pairing.consume(signature) {
            return self.peer_request(
                peer,
                "relogin_response",
                &json!({"error":"invalid or expired offer"}),
                5_000,
            );
        }
        let bytes = self.core.export_snapshot()?;
        let id = Uuid::new_v4().to_string();
        let response = json!({
            "transfer_id":id,"keys_data":serde_json::to_string(&self.core.keys()?)?,
            "chunk_count":bytes.len().div_ceil(PART_SIZE),"sha256":Core::snapshot_hash(&bytes)
        });
        self.peer_request(peer, "relogin_response", &response, 30_000)?;
        for (index, chunk) in bytes.chunks(PART_SIZE).enumerate() {
            ensure!(!self.stopped(), "Stopped");
            self.peer_request(
                peer,
                "relogin_chunk",
                &json!({
                    "transfer_id":id,"index":index,"data":STANDARD.encode(chunk)
                }),
                30_000,
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_a_current_explicit_offer_can_be_consumed_once() {
        let state = Pairing::default();
        for (time, valid) in [(Instant::now() - WINDOW, false), (Instant::now(), true)] {
            *state.offer.lock().unwrap() = Some((time, Core::snapshot_hash(b"test")));
            assert!(!state.consume("other"));
            assert_eq!(state.consume("test"), valid);
            assert!(!state.consume("test"));
        }
    }

    #[test]
    fn import_is_non_destructive() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("existing");
        let core = Core::open(&path, "Test")?;
        let message = core.send(huginn_core::SAVED_MESSAGES, "local history")?;
        let id = string(&message, "msg_id")?;
        let profile = || -> Result<_> {
            Ok(TransferredProfile {
                account: string(&core.me()?, "peer_key")?.into(),
                keys: core.keys()?,
                snapshot: core.export_snapshot()?,
            })
        };
        assert!(profile()?.apply_to_new(&path).is_err());
        let target = dir.path().join("other");
        let mut corrupt = profile()?;
        corrupt.snapshot.truncate(6);
        assert!(corrupt.apply_to_new(&target).is_err());
        assert!(!target.exists());
        let restored = profile()?.apply_to_new(&target)?;
        assert_eq!(restored.me()?["peer_key"], core.me()?["peer_key"]);
        assert_eq!(restored.message(id)?["text"], "local history");
        assert_eq!(core.message(id)?["text"], "local history");
        Ok(())
    }
}
