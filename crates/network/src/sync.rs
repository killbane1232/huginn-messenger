//! Version 1 state-sync frames. Only a separate, authenticated endpoint of the
//! active account can request private history. All transfer state belongs to
//! this worker. No SQLite or application mutex spans a network request.
use crate::{
    directory::{array, escape, peer_key, string},
    Runtime,
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{DateTime, Utc};
use huginn_core::Core;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{
    atomic::Ordering,
    mpsc::{Receiver, RecvTimeoutError},
};
use std::time::{Duration, Instant};
use uuid::Uuid;

const PART: usize = 32768;
const LIMIT: usize = 4096;
const TIMEOUT: Duration = Duration::from_secs(45);

struct Transfer {
    id: String,
    checkpoint: i64,
    hash: String,
    chunks: Vec<Option<Vec<u8>>>,
    received: usize,
}
struct Request {
    id: String,
    progress: Instant,
    response: Option<Transfer>,
}
struct Sending {
    peer: String,
    id: String,
    checkpoint: i64,
    data: Vec<u8>,
    index: usize,
}
struct Saved {
    peer: String,
    file: String,
    next: usize,
}
#[derive(Default)]
struct State {
    incoming: HashMap<String, Request>,
    outgoing: HashMap<String, (String, i64)>,
    sending: VecDeque<Sending>,
    saved: VecDeque<Saved>,
}

fn equivalent(me: &Value, peer: &str, record: &Value) -> Result<bool> {
    let seen = DateTime::parse_from_rfc3339(string(record, "last_seen")?)?.timestamp();
    let ttl = record["ttl_seconds"].as_i64().unwrap_or_default();
    Ok(ttl > 0
        && seen.saturating_add(ttl) > Utc::now().timestamp()
        && record["id"] == peer
        && peer != string(me, "peer_id")?
        && record["is_fake"] != true
        && record["encryption_key"] == me["encryption_key"]
        && peer_key(record)? == string(me, "peer_key")?)
}

impl Transfer {
    fn new(v: &Value) -> Result<Self> {
        let count = v["chunk_count"].as_u64().context("missing chunk count")?;
        let checkpoint = v["checkpoint"].as_i64().context("missing checkpoint")?;
        let hash = string(v, "sha256")?;
        ensure!(
            (1..=LIMIT as u64).contains(&count) && checkpoint > 0 && hash.len() == 64,
            "invalid state manifest"
        );
        Ok(Self {
            id: string(v, "transfer_id")?.into(),
            checkpoint,
            hash: hash.into(),
            chunks: vec![None; count as usize],
            received: 0,
        })
    }

    fn accept(&mut self, chunk: &Value) -> Result<bool> {
        ensure!(chunk["transfer_id"] == self.id, "wrong transfer");
        let index = usize::try_from(chunk["index"].as_u64().context("missing chunk index")?)?;
        let data = string(chunk, "data")?;
        ensure!(
            index < self.chunks.len() && data.len() <= PART.div_ceil(3) * 4,
            "invalid state chunk"
        );
        if self.chunks[index].is_some() {
            return Ok(false);
        }
        let bytes = STANDARD.decode(data)?;
        ensure!(bytes.len() <= PART, "oversized state chunk");
        self.chunks[index] = Some(bytes);
        self.received += 1;
        Ok(true)
    }

    fn assemble(self) -> Result<Vec<u8>> {
        ensure!(self.received == self.chunks.len(), "missing state chunks");
        let bytes = self
            .chunks
            .into_iter()
            .flatten()
            .flatten()
            .collect::<Vec<_>>();
        ensure!(
            Core::snapshot_hash(&bytes) == self.hash,
            "state checksum mismatch"
        );
        Ok(bytes)
    }
}

impl Runtime {
    pub fn is_replica(&self, peer: &str) -> Result<bool> {
        if peer == self.node.address || crate::rns::address(peer).is_err() {
            return Ok(false);
        }
        let record = self.get(&format!("/api/v1/peers/{peer}"))?;
        equivalent(&self.core.me()?, peer, &record)
    }

    pub fn sync_loop(&self, rx: Receiver<(String, Value)>) {
        let mut state = State::default();
        let mut deadline = Instant::now();
        while !self.stopped() {
            let timeout = if state.sending.is_empty() && state.saved.is_empty() {
                deadline.saturating_duration_since(Instant::now())
            } else {
                Duration::ZERO
            };
            match rx.recv_timeout(timeout) {
                Ok((peer, frame)) if !peer.is_empty() => {
                    let _ = self.handle_sync(&mut state, &peer, &frame);
                }
                Ok(_) => deadline = Instant::now(),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
            if self.stopped() {
                break;
            }
            // Handle inbound frames between every pair of sends. If two devices
            // are synchronizing large histories in both directions, neither
            // should fill the other's bounded dispatch queue.
            if let Some(send) = state.sending.pop_front() {
                let _ = self.send_part(&mut state, send);
            } else if let Some(saved) = state.saved.pop_front() {
                let _ = self.fetch_saved(&mut state, saved);
            }
            if Instant::now() >= deadline {
                state.incoming.retain(|_, r| r.progress.elapsed() < TIMEOUT);
                let active = self.connected.load(Ordering::Acquire)
                    && self.request_sync(&mut state).unwrap_or_default();
                // A lone device need not rediscover its own account on every heartbeat.
                deadline = Instant::now() + Duration::from_secs(if active { 15 } else { 60 });
            }
        }
    }

    fn request_sync(&self, state: &mut State) -> Result<bool> {
        let me = self.core.me()?;
        let path = format!(
            "/api/v1/keys/{}?signature={}",
            escape(string(&me, "login")?),
            escape(string(&me, "signature_key")?)
        );
        let peers = self.get(&path)?;
        let mut active = false;
        for record in array(&peers)? {
            if self.stopped() {
                break;
            }
            let Some(peer) = record["id"].as_str() else {
                continue;
            };
            if crate::rns::address(peer).is_err() || !equivalent(&me, peer, record).unwrap_or(false)
            {
                continue;
            }
            active = true;
            if state.incoming.contains_key(peer) {
                continue;
            }
            let id = Uuid::new_v4().to_string();
            if self
                .peer_request(peer, "state_sync_request", &json!({"request_id":id}), 12000)
                .is_ok()
            {
                state.incoming.insert(
                    peer.into(),
                    Request {
                        id,
                        progress: Instant::now(),
                        response: None,
                    },
                );
            }
        }
        Ok(active)
    }

    fn send_sync(&self, state: &mut State, peer: &str, request: &Value) -> Result<()> {
        ensure!(
            !state.sending.iter().any(|sending| sending.peer == peer),
            "transfer in progress"
        );
        // Never rely on cached discovery: the source device may have switched profiles.
        ensure!(self.is_replica(peer)?, "unrelated device");
        let me = self.core.me()?;
        let (checkpoint, data) = self.core.export_state(peer, string(&me, "peer_key")?)?;
        let queued: usize = state.sending.iter().map(|s| s.data.len()).sum();
        ensure!(
            queued + data.len() <= PART * LIMIT,
            "state transfer queue full"
        );
        let id = Uuid::new_v4().to_string();
        let manifest = json!({
            "request_id":request["request_id"].as_str().unwrap_or_default(),
            "transfer_id":id, "checkpoint":checkpoint, "chunk_count":data.len().div_ceil(PART),
            "sha256":Core::snapshot_hash(&data)
        });
        self.peer_request(peer, "state_sync_manifest", &manifest, 12000)?;
        state.sending.push_back(Sending {
            peer: peer.into(),
            id,
            checkpoint,
            data,
            index: 0,
        });
        Ok(())
    }

    fn send_part(&self, state: &mut State, mut send: Sending) -> Result<()> {
        let start = send.index * PART;
        let end = (start + PART).min(send.data.len());
        let part = json!({"transfer_id":send.id,"index":send.index,"data":STANDARD.encode(&send.data[start..end])});
        self.peer_request(&send.peer, "state_sync_chunk", &part, 30000)?;
        if end == send.data.len() {
            state.outgoing.insert(send.peer, (send.id, send.checkpoint));
        } else {
            send.index += 1;
            state.sending.push_back(send);
        }
        Ok(())
    }

    fn handle_sync(&self, state: &mut State, peer: &str, frame: &Value) -> Result<()> {
        let body = &frame["data"];
        match string(frame, "type")? {
            "state_sync_request" => self.send_sync(state, peer, body)?,
            "state_sync_manifest" => {
                let request = state
                    .incoming
                    .get_mut(peer)
                    .context("unsolicited state manifest")?;
                let id = body["request_id"].as_str().unwrap_or_default();
                ensure!(
                    (id.is_empty() || id == request.id) && request.response.is_none(),
                    "stale manifest"
                );
                if body["error"].as_str().is_some_and(|s| !s.is_empty()) {
                    state.incoming.remove(peer);
                } else {
                    request.response = Some(Transfer::new(body)?);
                    request.progress = Instant::now();
                }
            }
            "state_sync_chunk" => {
                let request = state
                    .incoming
                    .get_mut(peer)
                    .context("unsolicited state transfer")?;
                let transfer = request
                    .response
                    .as_mut()
                    .context("state transfer missing manifest")?;
                if !transfer.accept(body)? {
                    return Ok(());
                }
                request.progress = Instant::now();
                if transfer.received == transfer.chunks.len() {
                    let transfer = request.response.take().context("missing state transfer")?;
                    state.incoming.remove(peer);
                    let checkpoint = transfer.checkpoint;
                    let ack = json!({"transfer_id":transfer.id,"checkpoint":checkpoint});
                    let bytes = transfer.assemble()?;
                    ensure!(self.is_replica(peer)?, "sender changed profile");
                    let me = self.core.me()?;
                    let changed = self.core.import_state(
                        peer,
                        string(&me, "peer_key")?,
                        checkpoint,
                        &bytes,
                    )?;
                    if changed > 0 {
                        self.changed();
                        let _ = self.watch.try_send(());
                    }
                    self.peer_request(peer, "state_sync_ack", &ack, 12000)?;
                    for part in array(&self.core.pending_saved_files()?)? {
                        let file = string(part, "file_id")?;
                        if !state.saved.iter().any(|s| s.file == file && s.peer == peer) {
                            state.saved.push_back(Saved {
                                peer: peer.into(),
                                file: file.into(),
                                next: 0,
                            });
                        }
                    }
                }
            }
            "state_sync_ack" => {
                let (id, checkpoint) = state.outgoing.get(peer).context("unsolicited state ACK")?;
                ensure!(
                    body["transfer_id"] == *id && body["checkpoint"] == *checkpoint,
                    "wrong state ACK"
                );
                if body["error"].as_str().is_none_or(str::is_empty) {
                    self.core.acknowledge_state(peer, *checkpoint)?;
                }
                state.outgoing.remove(peer);
            }
            _ => {}
        }
        Ok(())
    }

    fn fetch_saved(&self, state: &mut State, mut item: Saved) -> Result<()> {
        let Some(index) = self.core.next_saved_chunk(&item.file, item.next)? else {
            if item.next > 0 {
                self.changed();
            }
            return Ok(());
        };
        let response = self.pull_chunk(&item.peer, &item.file, index)?;
        let bytes = STANDARD.decode(string(&response, "data")?)?;
        let ttl = response["ttl_seconds"].as_i64().unwrap_or(31_536_000);
        self.core
            .store_replica_chunk(&item.file, index, &bytes, ttl)?;
        item.next = index + 1;
        if item.next.is_multiple_of(32) {
            self.changed();
        }
        state.saved.push_back(item);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_out_of_order_chunks_and_replay() -> Result<()> {
        let mut manifest = json!({"transfer_id":"t","checkpoint":1,"sha256":Core::snapshot_hash(b"abcdef"),"chunk_count":2});
        let mut transfer = Transfer::new(&manifest)?;
        let part = json!({"transfer_id":"t","index":1,"data":STANDARD.encode("def")});
        assert!(transfer.accept(&part)?);
        assert!(!transfer.accept(&part)?);
        assert!(
            transfer.accept(&json!({"transfer_id":"t","index":0,"data":STANDARD.encode("abc")}))?
        );
        assert_eq!(transfer.assemble()?, b"abcdef");
        manifest["chunk_count"] = json!(4097);
        assert!(Transfer::new(&manifest).is_err());
        Ok(())
    }
    #[test]
    fn directory_record_must_identify_the_same_live_account() -> Result<()> {
        let sign = STANDARD.encode([1; 32]);
        let me = json!({"peer_id":"a","peer_key":format!("alice:{sign}"),"encryption_key":"x"});
        let mut record = json!({"id":"b","login":"alice","signature_key":sign,"encryption_key":"x",
            "ttl_seconds":120,"last_seen":Utc::now().to_rfc3339()});
        assert!(equivalent(&me, "b", &record)?);
        assert!(!equivalent(&me, "c", &record)?);
        record["encryption_key"] = json!("y");
        assert!(!equivalent(&me, "b", &record)?);
        record["encryption_key"] = json!("x");
        record["ttl_seconds"] = json!(0);
        assert!(!equivalent(&me, "b", &record)?);
        Ok(())
    }
}
