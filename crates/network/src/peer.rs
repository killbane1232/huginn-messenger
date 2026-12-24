//! Incoming application frames. Handle responses independently of servicing
//! requests so a reverse RPC cannot block the ACK that would complete it.
use crate::{
    directory::{array, peer_key, split_key, string},
    Runtime,
};
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use huginn_wire::{registered_hash, Envelope};
use serde_json::{json, Value};
use std::sync::mpsc::{Receiver, SyncSender};

impl Runtime {
    pub fn peer_request(&self, to: &str, kind: &str, data: &Value, timeout_ms: i32) -> Result<()> {
        let body = serde_json::to_vec(&json!({"type":kind,"data":data}))?;
        let response = self.node.call(to, "/huginn/v1", &body, timeout_ms)?;
        if let Ok(value) = serde_json::from_slice::<Value>(&response) {
            ensure!(
                value["error"].as_str().is_none_or(str::is_empty),
                "Peer declined request"
            );
        }
        Ok(())
    }

    pub fn dispatch(&self, jobs: SyncSender<(String, Value)>) {
        while let Ok(packet) = self.node.next() {
            if self.stopped() {
                break;
            }
            if packet.len() < 33 {
                continue;
            }
            let Ok(peer) = std::str::from_utf8(&packet[1..33]) else {
                continue;
            };
            let data = &packet[33..];
            if packet[0] == 1 {
                if peer == self.server && data == b"muninn/inbox/v1" {
                    let _ = self.watch.try_send(());
                }
                continue;
            }
            let Ok(value) = serde_json::from_slice::<Value>(data) else {
                continue;
            };
            let body = &value["data"];
            match value["type"].as_str().unwrap_or_default() {
                "state_sync_request"
                | "state_sync_manifest"
                | "state_sync_chunk"
                | "state_sync_ack" => {
                    let _ = self.sync.try_send((peer.into(), value));
                }
                "relogin_response" | "relogin_chunk" => self.pairing.accept(peer, value),
                "chunk_store_ack" => {
                    if let Some(id) = body["request_id"].as_str() {
                        if let Some(tx) = self.acks.lock().unwrap().get(&(peer.into(), id.into())) {
                            let _ = tx.try_send(body["error"].is_null() || body["error"] == "");
                        }
                    }
                }
                "chunk_data" => {
                    if let (Some(file), Some(index)) =
                        (body["file_id"].as_str(), body["chunk_index"].as_u64())
                    {
                        if let Some(tx) = self.pulls.lock().unwrap().get(&(
                            peer.into(),
                            file.into(),
                            index as usize,
                        )) {
                            let _ = tx.try_send(body.clone());
                        }
                    }
                }
                "chat" | "relogin_request" | "chunk_get" | "chunk_store" | "chunk_store_batch" => {
                    // A saturated receiver deliberately sends no storage ACK.
                    // The durable sender will retry from its local outbox.
                    let _ = jobs.try_send((peer.into(), value));
                }
                _ => {}
            }
        }
    }
    pub fn peer_loop(&self, jobs: Receiver<(String, Value)>) {
        for (peer, frame) in jobs {
            if self.stopped() {
                break;
            }
            let data = &frame["data"];
            match frame["type"].as_str().unwrap_or_default() {
                "chat" => {
                    if self.receive_chat(&peer, data).is_err() {
                        let _ = self.watch.try_send(());
                    }
                }
                "relogin_request" => {
                    let _ = self.send_profile(&peer, data);
                }
                "chunk_get" => {
                    let _ = self.serve_chunk(&peer, data);
                }
                "chunk_store" => {
                    let _ = self.store(data);
                }
                "chunk_store_batch" => {
                    let result = array(&data["chunks"]).and_then(|chunks| {
                        ensure!(!chunks.is_empty() && chunks.len() <= 16, "Invalid batch");
                        chunks.iter().try_for_each(|part| self.store(part))
                    });
                    if let Ok(request) = string(data, "request_id") {
                        let mut ack = json!({"request_id":request});
                        if result.is_err() {
                            ack["error"] = "storage failed".into()
                        }
                        let _ = self.peer_request(&peer, "chunk_store_ack", &ack, 10_000);
                    }
                }
                _ => {}
            }
        }
    }

    fn receive_chat(&self, peer: &str, data: &Value) -> Result<()> {
        let me = self.core.me()?;
        ensure!(data["recipient_key"] == me["peer_key"], "Wrong recipient");
        let id = string(data, "msg_id")?;
        if !self.core.message(id)?.is_null() {
            return Ok(());
        }
        // Never trust a frame's 'from' account. The RNS source is an
        // authenticated device address. Resolve it through the directory.
        let sender = self.get(&format!("/api/v1/peers/{peer}"))?;
        ensure!(sender["id"] == peer, "Wrong device");
        let key = peer_key(&sender)?;
        let (login, _) = split_key(&key)?;
        self.core.upsert_peer(&sender)?;
        self.core
            .receive(&json!({"msg_id":id,"text":string(data,"text")?,
            "timestamp":string(data,"timestamp")?,"author_key":key,"from":login,"chat_id":key}))?;
        self.changed();
        Ok(())
    }

    fn store(&self, part: &Value) -> Result<()> {
        let file = string(part, "file_id")?;
        let index = part["chunk_index"].as_u64().context("Chunk index")? as usize;
        let bytes = STANDARD.decode(string(part, "data")?)?;
        let hash = registered_hash(&bytes);
        ensure!(part["hash"] == hash, "Wrong chunk hash");
        let env = Envelope::from_bytes(&bytes)?;
        ensure!(
            env.message_id == file && env.chunk_index == index,
            "Wrong chunk identity"
        );
        let (_, sign) = split_key(string(part, "sender_id")?)?;
        env.verify(sign)?;
        let signature = string(part, "signature")?;
        huginn_wire::verify(
            sign,
            format!("muninn/expected/v1\n{file}\n{index}\n{hash}").as_bytes(),
            signature,
        )?;
        let ttl = part["ttl_seconds"].as_i64().unwrap_or_default();
        ensure!((1..=31_536_000).contains(&ttl), "Invalid TTL");
        self.core.store_chunk(file, index, &bytes, ttl)?;
        Ok(())
    }

    fn serve_chunk(&self, peer: &str, data: &Value) -> Result<()> {
        let id = string(data, "file_id")?;
        let index = data["chunk_index"].as_u64().context("Chunk index")? as usize;
        let mut part = self.core.chunk(id, index)?;
        if part.is_null() && self.is_replica(peer)? {
            part = self.core.replica_chunk(id, index)?;
        }
        if part.is_null() {
            bail!("Unavailable chunk")
        }
        self.peer_request(peer,"chunk_data",&json!({
            "file_id":id,"chunk_index":index,"data":part["data"],"ttl_seconds":part["ttl_seconds"]
        }),10_000)
    }
}
