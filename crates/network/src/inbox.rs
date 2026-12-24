use crate::{
    directory::{array, escape, split_key, string},
    Runtime,
};
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use huginn_wire::{decrypt_message, registered_hash, Envelope};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::time::{Duration, Instant};

const HEARTBEAT: Duration = Duration::from_secs(15);
const SWEEP: Duration = Duration::from_secs(300);

pub(super) struct Scan {
    recipients: Vec<String>,
    done: SyncSender<bool>,
}
#[derive(Default)]
struct Subscription {
    keys: Vec<String>,
    proofs: Vec<Value>,
    cursor: String,
    sweep: Option<Instant>,
    registered: Option<Instant>,
    legacy: Option<Instant>,
    pending: Option<(String, bool, Receiver<bool>)>,
}

impl Runtime {
    // Presence runs independently of attachment transfers and placement ACKs.
    pub fn watch_loop(&self, wake: Receiver<()>, scans: SyncSender<Scan>) {
        let mut subscription = Subscription::default();
        let mut interval = HEARTBEAT;
        while !self.stopped() {
            let result = self.reconcile(&mut subscription, &scans);
            if self.stopped() {
                break;
            }
            self.presence(result.as_ref().err());
            if result.is_err() {
                subscription = Subscription::default();
                interval = (interval * 2).min(Duration::from_secs(60));
            } else {
                interval = HEARTBEAT;
            }
            let _ = wake.recv_timeout(interval);
        }
    }

    fn subscribe(&self, state: &mut Subscription) -> Result<()> {
        let me = self.core.me()?;
        let login = string(&me, "login")?;
        let own = string(&me, "peer_key")?;
        let groups = self.core.groups()?;
        let mut recipients = vec![own.to_owned()];
        for g in array(&groups)? {
            recipients.push(format!(
                "{}:{}",
                string(g, "uid")?,
                string(g, "sign_public")?
            ));
        }
        recipients.sort();
        if state.keys == recipients
            && state
                .registered
                .is_some_and(|t| t.elapsed() < Duration::from_secs(43_200))
        {
            return Ok(());
        }
        let config = self.core.config()?;
        let servers: Vec<String> = serde_json::from_value(config["muninn_servers"].clone())?;
        let keys = self.core.keys()?;
        let request = keys.registration(
            &self.node.address,
            login,
            string(&config, "peer_flag")?,
            &servers,
            false,
        )?;
        self.post("/api/v1/peers", &request)?;
        let mut proofs = Vec::new();
        for key in &recipients {
            let proof = if key == own {
                keys.inbox_recipient(&self.node.address, key)?
            } else {
                let (uid, _) = split_key(key)?;
                let group = self.core.group_keys(uid)?;
                let request = group.registration(uid, uid, "very_thick", &[], true)?;
                self.post("/api/v1/peers", &request)?;
                group.inbox_recipient(&self.node.address, key)?
            };
            proofs.push(proof);
        }
        *state = Subscription {
            keys: recipients,
            proofs,
            registered: Some(Instant::now()),
            ..Default::default()
        };
        Ok(())
    }
    fn reconcile(&self, state: &mut Subscription, scans: &SyncSender<Scan>) -> Result<()> {
        self.subscribe(state)?;
        if let Some((cursor, swept, rx)) = state.pending.take() {
            match rx.try_recv() {
                Ok(true) => {
                    state.cursor = cursor;
                    if swept {
                        state.sweep = Some(Instant::now())
                    }
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    state.pending = Some((cursor, swept, rx))
                }
                // Keep the last confirmed cursor on interruption.
                _ => state.sweep = None,
            }
        }
        let mut sweep = state.sweep.is_none_or(|t| t.elapsed() >= SWEEP);
        let mut changed = Vec::new();
        let mut cursor = String::new();
        if state.legacy.is_none_or(|t| t.elapsed() >= SWEEP) {
            let mut request = json!({"cursor":state.cursor});
            if state.cursor.is_empty() {
                request["recipients"] = json!(state.proofs)
            }
            let mut response = self.rpc("/api/v1/inbox/watch", Some(&request))?;
            if matches!(response.status, 409 | 428) {
                if response.status == 428 {
                    state.registered = None;
                    self.subscribe(state)?;
                }
                response = self.rpc(
                    "/api/v1/inbox/watch",
                    Some(&json!({"cursor":"","recipients":state.proofs})),
                )?;
                sweep = true;
            }
            if matches!(response.status, 404 | 405) {
                state.legacy = Some(Instant::now());
            } else {
                let body = response.value()?;
                cursor = string(&body, "cursor")?.into();
                for recipient in array(&body["changed"])? {
                    if let Some(s) = recipient
                        .as_str()
                        .filter(|s| state.keys.iter().any(|k| k == s))
                    {
                        changed.push(s.to_string())
                    }
                }
            }
        }
        if cursor.is_empty() {
            self.post(
                &format!("/api/v1/peers/{}/heartbeat", self.node.address),
                &json!({"ttl_seconds":120}),
            )?;
            sweep = true;
        }
        if state.pending.is_some() {
            return Ok(());
        }
        if sweep {
            changed.clone_from(&state.keys);
        }
        if changed.is_empty() {
            state.cursor = cursor;
        } else {
            let (done, rx) = sync_channel(1);
            if scans
                .try_send(Scan {
                    recipients: changed,
                    done,
                })
                .is_ok()
            {
                state.pending = Some((cursor, sweep, rx));
            }
        }
        Ok(())
    }

    pub fn receive_loop(&self, rx: Receiver<Scan>) {
        let mut cursors = HashMap::<String, i64>::new();
        for job in rx {
            if self.stopped() {
                break;
            }
            let mut ok = true;
            for recipient in job.recipients {
                if self.stopped() {
                    return;
                }
                let last = cursors.entry(recipient.clone()).or_default();
                if self.scan(&recipient, last).is_err() {
                    ok = false;
                }
            }
            let _ = job.done.try_send(ok);
        }
    }

    fn scan(&self, recipient: &str, last: &mut i64) -> Result<()> {
        let rows = self.records(&format!(
            "/api/v1/recipient/chunks?date_from={}&recipient_id={}&",
            *last - 1,
            escape(recipient)
        ))?;
        let mut messages = BTreeMap::<String, Vec<Value>>::new();
        let mut newest = *last;
        for row in rows {
            if row["persist"] == true || row["recipient_id"] != recipient {
                continue;
            }
            let id = string(&row, "file_id")?.to_owned();
            newest = newest
                .max(row["updated_at"].as_i64().unwrap_or(0))
                .max(row["created_at"].as_i64().unwrap_or(0));
            messages.entry(id).or_default().push(row);
        }
        let mut ok = true;
        for (id, rows) in messages {
            if self.stopped() {
                bail!("Stopped")
            }
            if self.collect(recipient, &id, &rows).is_err() {
                ok = false;
            }
        }
        ensure!(ok, "Pending inbox transfers");
        *last = newest;
        Ok(())
    }
    fn collect(&self, recipient: &str, id: &str, rows: &[Value]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let sender = string(&rows[0], "sender_id")?;
        let (login, sign) = split_key(sender)?;
        if !self.core.has_message(id)? {
            let (keys, chat) = if self.core.me()?["peer_key"] == recipient {
                (self.core.keys()?, sender)
            } else {
                let (uid, _) = split_key(recipient)?;
                let keys = self.core.group_keys(uid)?;
                ensure!(keys.account_key(uid) == recipient, "Wrong group");
                (keys, uid)
            };
            let parts = self.assemble(id, sender, rows, false)?;
            let mut message = decrypt_message(&keys, sign, &parts)?;
            ensure!(message["msg_id"] == id, "Unexpected message id");
            message["chat_id"] = chat.into();
            message["author_key"] = sender.into();
            message["from"] = login.into();
            self.core.receive(&message)?;
            if !array(&message["files"])?.is_empty() {
                let _ = self.downloads.try_send(());
            }
            self.changed();
            // The authenticated sender may no longer be online. Lookup is
            // optional for rendering, but useful for a subsequent reply.
            if self.core.peer(sender)?["encryption_key"]
                .as_str()
                .unwrap_or_default()
                .is_empty()
            {
                let _ = self.lookup(sender);
            }
        }
        Ok(())
    }

    // Metadata and the pending download are committed by core.receive in a
    // single transaction. File pulls do not delay delivery of later texts.
    pub fn download_loop(&self, wake: Receiver<()>) {
        let mut retry = false;
        while !self.stopped() {
            if retry {
                let _ = wake.recv_timeout(Duration::from_secs(30));
            } else if wake.recv().is_err() {
                break;
            }
            if self.stopped() {
                break;
            }
            retry = false;
            if !self.connected.load(std::sync::atomic::Ordering::Acquire) {
                continue;
            }
            let Ok(files) = self.core.file_downloads() else {
                retry = true;
                continue;
            };
            for file in files.as_array().into_iter().flatten() {
                if self.stopped() {
                    return;
                }
                if file["status"] == "downloading" && self.download(file).is_err() {
                    retry = true;
                }
            }
        }
    }

    fn download(&self, file: &Value) -> Result<()> {
        let file_id = string(file, "file_id")?;
        let n = file["total_chunks"].as_u64().context("File size")? as usize;
        ensure!(n > 0, "Empty manifest");
        if self.core.has_file(file_id, n)? || !self.core.download_allowed(file_id)? {
            return Ok(());
        }
        let sender = string(file, "author_key")?;
        let manifest = self.records(&format!("/api/v1/files/{}/chunks?", escape(file_id)))?;
        self.assemble(file_id, sender, &manifest, true)?;
        ensure!(self.core.has_file(file_id, n)?, "Incomplete attachment");
        self.changed();
        Ok(())
    }

    fn assemble(
        &self,
        id: &str,
        sender: &str,
        rows: &[Value],
        file: bool,
    ) -> Result<Vec<Envelope>> {
        let mut parts = BTreeMap::new();
        let mut received = std::collections::HashSet::new();
        let mut total = None;
        let mut failed = std::collections::HashSet::new();
        let (_, sign) = split_key(sender)?;
        for row in rows {
            if self.stopped() {
                bail!("Stopped")
            }
            if row["file_id"] != id
                || row["sender_id"] != sender
                || (row["persist"] == true) != file
            {
                continue;
            }
            let index = row["chunk_index"].as_u64().context("Missing chunk index")? as usize;
            if received.contains(&index) {
                continue;
            }
            if file && index.is_multiple_of(16) && !self.core.download_allowed(id)? {
                bail!("Download cancelled")
            }
            // A dead endpoint must not cost a new timeout on every part.
            // Failed holders are eligible on the next reconciliation.
            let holder = string(row, "peer_id")?;
            if failed.contains(holder) {
                continue;
            }
            if let Ok(part) = self.fetch(row, id, index, sign) {
                if total.is_some_and(|n| n != part.total_chunks) {
                    continue;
                }
                total = Some(part.total_chunks);
                received.insert(index);
                if file {
                    if received.len().is_multiple_of(32) {
                        self.changed()
                    }
                } else {
                    parts.insert(index, part);
                }
            } else {
                failed.insert(holder);
            }
        }
        ensure!(Some(received.len()) == total, "Incomplete manifest");
        Ok(parts.into_values().collect())
    }

    fn fetch(&self, row: &Value, id: &str, index: usize, sign: &str) -> Result<Envelope> {
        let local = self.core.chunk(id, index)?;
        let hash = string(row, "hash")?;
        let check = |bytes: &[u8]| -> Result<Envelope> {
            ensure!(registered_hash(bytes) == hash, "Mismatched chunk hash");
            let part = Envelope::from_bytes(bytes)?;
            ensure!(
                part.message_id == id && part.chunk_index == index,
                "Wrong chunk"
            );
            part.verify(sign)?;
            Ok(part)
        };
        if let Some(encoded) = local["data"].as_str() {
            if let Ok(part) = check(&STANDARD.decode(encoded)?) {
                return Ok(part);
            }
        }
        let peer = string(row, "peer_id")?;
        ensure!(peer != self.node.address, "Local chunk unavailable");
        let value = self.pull_chunk(peer, id, index)?;
        let bytes = STANDARD.decode(string(&value, "data")?)?;
        let part = check(&bytes)?;
        let ttl = row["ttl"].as_i64().unwrap_or(604800);
        let created = row["created_at"]
            .as_i64()
            .unwrap_or(chrono::Utc::now().timestamp());
        let remaining = created
            .saturating_add(ttl)
            .saturating_sub(chrono::Utc::now().timestamp());
        ensure!(remaining > 0, "Expired chunk");
        self.core
            .store_chunk(id, index, &bytes, remaining.min(31_536_000))?;
        Ok(part)
    }
    pub fn pull_chunk(&self, peer: &str, id: &str, index: usize) -> Result<Value> {
        let (tx, rx) = sync_channel(1);
        let key = (peer.to_string(), id.to_string(), index);
        self.pulls.lock().unwrap().insert(key.clone(), tx);
        let result = self
            .peer_request(
                peer,
                "chunk_get",
                &json!({"file_id":id,"chunk_index":index}),
                12_000,
            )
            .and_then(|_| Ok(rx.recv_timeout(Duration::from_secs(12))?));
        self.pulls.lock().unwrap().remove(&key);
        result
    }
}
