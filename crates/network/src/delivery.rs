use crate::{
    directory::{array, escape, peer_key, string},
    rns, Runtime,
};
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::sync::{
    atomic::Ordering,
    mpsc::{sync_channel, Receiver},
};
use std::time::{Duration, Instant};
use uuid::Uuid;

const PAGE: usize = 256;

#[derive(Default)]
struct Delivery {
    advertised: HashSet<(String, usize, String)>,
    direct: HashSet<String>,
    last_cleanup: Option<Instant>,
}

enum Progress {
    Idle,
    Retry,
    Restart,
}

fn index(part: &Value) -> Result<usize> {
    Ok(part["chunk_index"].as_u64().context("Chunk index")? as usize)
}

fn plain_text(message: &Value) -> bool {
    message["delivery_status"] == "queued"
        && message["revision"].as_i64().unwrap_or_default() == 0
        && [
            "files",
            "reply_markup",
            "reply_parameters",
            "group_invitation",
            "callback_query",
        ]
        .iter()
        .all(|k| message[k].is_null())
}

impl Runtime {
    pub fn send_loop(&self, wake: Receiver<()>) {
        let mut state = Delivery::default();
        let mut delay = 15;
        while !self.stopped() {
            if state
                .last_cleanup
                .is_none_or(|t| t.elapsed() >= Duration::from_secs(3600))
            {
                let _ = self.core.expire_chunks();
                state = Delivery {
                    last_cleanup: Some(Instant::now()),
                    ..Default::default()
                };
            }
            // With no queued work only the hourly cleanup is needed. A send,
            // restored connection or app resume always bypasses the delay.
            let timeout = match self.distribute(&mut state, &wake) {
                Ok(Progress::Idle) => 3600,
                Ok(Progress::Restart) => {
                    delay = 15;
                    continue;
                }
                Ok(Progress::Retry) | Err(_) => delay,
            };
            delay = if wake.recv_timeout(Duration::from_secs(timeout)).is_ok() {
                15
            } else {
                (delay * 2).min(300)
            };
        }
    }

    fn distribute(&self, state: &mut Delivery, wake: &Receiver<()>) -> Result<Progress> {
        // A reconnected directory may have lost its registration table.
        if self.refresh_placements.swap(false, Ordering::AcqRel) {
            state.advertised.clear();
        }
        let mut offset = 0;
        let mut relays = None;
        let mut file_relays = None;
        let mut unavailable = HashSet::new();
        while !self.stopped() {
            if wake.try_recv().is_ok() {
                return Ok(Progress::Restart);
            }
            let page = self.core.outbox_page(PAGE, offset)?;
            let parts = array(&page)?;
            if parts.is_empty() {
                break;
            }
            // Message envelopes take precedence over bulk attachment data.
            let mut files = BTreeMap::<(bool, &str), Vec<&Value>>::new();
            for part in parts {
                files
                    .entry((part["persist"] == true, string(part, "file_id")?))
                    .or_default()
                    .push(part);
            }
            let mut deferred = HashSet::new();
            for ((persist, file), parts) in &files {
                if self.stopped() {
                    return Ok(Progress::Retry);
                }
                if !persist && state.direct.insert(file.to_string()) {
                    let _ = self.try_direct(file, string(parts[0], "recipient_id")?);
                }
            }
            if !self.connected.load(Ordering::Acquire) {
                return Ok(Progress::Retry);
            }
            // First advertise the sender's durable copy, including when
            // there is no eligible third party for offline placement.
            for ((persist, file), parts) in &files {
                if wake.try_recv().is_ok() {
                    return Ok(Progress::Restart);
                }
                let mut missing = Vec::new();
                for &part in parts {
                    let key = (
                        file.to_string(),
                        index(part)?,
                        string(part, "hash")?.to_owned(),
                    );
                    if !state.advertised.contains(&key) {
                        missing.push(part)
                    }
                }
                if !missing.is_empty() {
                    if self.register(file, &self.node.address, &missing).is_err() {
                        // Keep this file queued without blocking later messages.
                        deferred.insert(*file);
                        continue;
                    }
                    for part in &missing {
                        state.advertised.insert((
                            file.to_string(),
                            index(part)?,
                            string(part, "hash")?.into(),
                        ));
                    }
                    if !persist {
                        self.core.mark_registered_checked(
                            file,
                            index(missing[0])?,
                            string(missing[0], "hash")?,
                        )?;
                        self.changed();
                    }
                }
            }
            for ((persist, file), parts) in files {
                if deferred.contains(file) {
                    offset += parts.len();
                    continue;
                }
                if self.stopped() {
                    return Ok(Progress::Retry);
                }
                let (cache, path) = if persist {
                    (&mut file_relays, "/api/v1/peers/best/thick?n=5")
                } else {
                    (&mut relays, "/api/v1/peers/best?n=10")
                };
                let peers = cache.get_or_insert_with(|| self.get(path).unwrap_or(Value::Null));
                let recipient = parts[0]["recipient_id"].as_str().unwrap_or_default();
                let mut placed = 0;
                for peer in array(peers)? {
                    if self.stopped() || placed == parts.len() {
                        break;
                    }
                    let Some(to) = peer["id"].as_str() else {
                        continue;
                    };
                    if to == self.node.address
                        || unavailable.contains(to)
                        || rns::address(to).is_err()
                        || peer["is_fake"] == true
                        || peer_key(peer).as_deref().ok() == Some(recipient)
                    {
                        continue;
                    }
                    for batch in parts[placed..].chunks(16) {
                        // A new send can reorder pages. Restart at offset 0
                        // after the current ACK, even during a large upload.
                        if wake.try_recv().is_ok() {
                            return Ok(Progress::Restart);
                        }
                        if self.place(file, to, batch).is_err() {
                            unavailable.insert(to.to_owned());
                            break;
                        }
                        placed += batch.len();
                    }
                }
                // Successfully placed rows leave the active outbox. Preserve
                // the offset of remaining rows to avoid starving later files.
                offset += parts.len() - placed;
            }
            if parts.len() < PAGE {
                break;
            }
        }
        if offset == 0 {
            state.advertised.clear();
            state.direct.clear();
            return Ok(Progress::Idle);
        }
        Ok(Progress::Retry)
    }

    fn try_direct(&self, file: &str, key: &str) -> Result<()> {
        let message = self.core.message(file)?;
        if !plain_text(&message) {
            return Ok(());
        }
        let peer = self.core.peer(key)?;
        if peer["is_fake"] == true || peer["peer_key"] != key || peer["online"] != true {
            return Ok(());
        }
        let to = string(&peer, "id")?;
        self.peer_request(
            to,
            "chat",
            &json!({
                "from":self.node.address,"recipient_key":key,"msg_id":file,
                "text":message["text"],"timestamp":message["timestamp"]
            }),
            4_000,
        )
    }

    fn register(&self, file: &str, holder: &str, parts: &[&Value]) -> Result<()> {
        let chunks: Vec<_> = parts
            .iter()
            .map(|p| {
                json!({
                    "chunk_index":p["chunk_index"],"sender_id":p["sender_id"],
                    "recipient_id":p["recipient_id"],"hash":p["hash"],"signature":p["signature"],
                    "peer_id":holder,"persist":p["persist"],"ttl":p["ttl_seconds"]
                })
            })
            .collect();
        self.post(
            &format!("/api/v1/files/{}/chunks", escape(file)),
            &json!({"chunks":chunks}),
        )
    }

    fn place(&self, file: &str, to: &str, batch: &[&Value]) -> Result<()> {
        let request = Uuid::new_v4().to_string();
        let (tx, rx) = sync_channel(1);
        let key = (to.to_owned(), request.clone());
        self.acks.lock().unwrap().insert(key.clone(), tx);
        let result = self
            .peer_request(
                to,
                "chunk_store_batch",
                &json!({"request_id":request,"chunks":batch}),
                15_000,
            )
            .and_then(|_| Ok(rx.recv_timeout(Duration::from_secs(8))?));
        self.acks.lock().unwrap().remove(&key);
        ensure!(result?, "Storage declined");
        // Publish the holder only after its durable application-level ACK.
        self.register(file, to, batch)?;
        for part in batch {
            self.core
                .mark_placed_checked(file, index(part)?, string(part, "hash")?)?;
        }
        self.changed();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn plain_frames_must_not_lose_metadata() {
        let mut m = json!({"delivery_status":"queued","text":"hello"});
        assert!(plain_text(&m));
        for key in [
            "files",
            "reply_markup",
            "reply_parameters",
            "group_invitation",
            "callback_query",
        ] {
            m[key] = json!({});
            assert!(!plain_text(&m));
            m[key] = Value::Null;
        }
        m["revision"] = 1.into();
        assert!(!plain_text(&m));
    }
}
