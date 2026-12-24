//! Implementation of the Huginn transport interface using
//! rns-net's private node. All protocol and identity operations run in rns-net.
//! No shared instance, RPC service or public directory is required.
#![forbid(unsafe_code)]

mod driver;

use std::fs::File;
use std::path::Path;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, sync_channel, Receiver, Sender},
    Mutex,
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::{anyhow, ensure, Context, Result};
use rns_net::{storage, DestHash, Destination, IdentityHash, RnsNode};

use driver::{Driver, Event, Job, Listener};

const MAX_PAYLOAD: usize = 4 << 20;
const MAX_WIRE: usize = 2 * MAX_PAYLOAD + 4096;
const PEER_ROUTE: &str = "/huginn/v1";

pub fn address(raw: &str) -> Result<String> {
    let v = raw.trim();
    let v = v.strip_prefix("rns://").unwrap_or(v);
    ensure!(
        v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()),
        "Invalid Reticulum destination"
    );
    Ok(v.to_ascii_lowercase())
}

fn peer(hash: [u8; 16]) -> Destination {
    Destination::single_in("huginn", &["peer", "v1"], IdentityHash(hash))
}

// rns-net handlers exchange MessagePack values. A byte slice is always
// a Bin, even when the bytes also happen to describe a valid MessagePack value.
fn encode_bin(data: &[u8]) -> Vec<u8> {
    let mut value = Vec::with_capacity(data.len() + 5);
    rns_core::msgpack::pack_bin_into(data, &mut value);
    value
}

fn decode_bin(raw: &[u8]) -> Option<&[u8]> {
    match rns_core::msgpack::unpack_exact_ref(raw).ok()? {
        rns_core::msgpack::ValueRef::Bin(data) => Some(data),
        _ => None,
    }
}

fn frame(kind: u8, peer: DestHash, body: &[u8]) -> Vec<u8> {
    let mut result = Vec::with_capacity(33 + body.len());
    result.push(kind);
    result.extend_from_slice(peer.to_string().as_bytes());
    result.extend_from_slice(body);
    result
}

pub struct Node {
    pub address: String,
    events: Sender<Event>,
    incoming: Mutex<Receiver<Vec<u8>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
    closed: AtomicBool,
}

impl Node {
    /// Use the mobile app's existing "config" and "huginn.identity" files.
    /// Store routing state in a separate per-device directory.
    pub fn open(path: &Path) -> Result<Self> {
        ensure!(
            path.is_file() && path.file_name().is_some_and(|s| s == "config"),
            "Expected an existing Reticulum config file named config"
        );
        let root = path
            .parent()
            .context("missing RNS configuration directory")?;
        let state = root.join("rns-rust");
        std::fs::create_dir_all(&state)?;
        let guard = File::options()
            .create(true)
            .append(true)
            .open(state.join("node.lock"))?;
        guard.try_lock().context("RNS profile already in use")?;
        let identity = storage::load_or_create_identity_file(&root.join("huginn.identity"))?;
        let destination = peer(*identity.hash());
        let address = destination.hash.to_string();
        let private =
            zeroize::Zeroizing::new(identity.get_private_key().context("missing RNS identity")?);
        let public = identity.get_public_key().context("invalid RNS identity")?;
        let (events, rx) = channel();
        let (frames, incoming) = sync_channel(32);
        let callbacks = Listener(events.clone());
        let node = RnsNode::from_private_config(root, &state, None, Box::new(callbacks))?;
        node.register_destination_with_proof(&destination, Some(*private))?;
        node.register_link_destination_with_max_request_size(
            destination.hash.0,
            private[32..].try_into()?,
            public[32..].try_into()?,
            0,
            Some(MAX_WIRE),
        )?;
        let route = frames.clone();
        node.register_request_handler(PEER_ROUTE, None, move |_, _, data, remote| {
            let response = match (remote, decode_bin(data)) {
                (None, _) => r#"{"error":"identified RNS link required"}"#,
                (_, None) => r#"{"error":"invalid request data"}"#,
                (_, Some(body)) if body.len() > MAX_PAYLOAD => r#"{"error":"request too large"}"#,
                (Some((hash, _)), Some(data)) => {
                    let source = peer(*hash).hash;
                    if route.try_send(frame(0, source, data)).is_ok() {
                        "{}"
                    } else {
                        r#"{"error":"RNS receiver queue full"}"#
                    }
                }
            };
            Some(encode_bin(response.as_bytes()))
        })?;
        let worker = thread::Builder::new()
            .name("huginn-rns".into())
            .spawn(move || {
                let _guard = guard;
                Driver::run(node, identity, destination, rx, frames);
            })?;
        Ok(Self {
            address,
            events,
            incoming: Mutex::new(incoming),
            worker: Mutex::new(Some(worker)),
            closed: AtomicBool::new(false),
        })
    }

    pub fn call(&self, to: &str, path: &str, data: &[u8], timeout_ms: i32) -> Result<Vec<u8>> {
        ensure!(!self.closed.load(Ordering::Acquire), "RNS closed");
        ensure!(data.len() <= MAX_PAYLOAD, "RNS request too large");
        ensure!(timeout_ms > 0, "RNS timeout");
        let target = DestHash(
            hex::decode(address(to)?)?
                .try_into()
                .map_err(|_| anyhow!("invalid RNS address"))?,
        );
        let timeout = Duration::from_millis(timeout_ms.min(30_000) as u64);
        let (reply, result) = sync_channel(1);
        let job = Job {
            path: path.into(),
            data: encode_bin(data),
            deadline: Instant::now() + timeout,
            reply,
        };
        self.events
            .send(Event::Call(target, job))
            .map_err(|_| anyhow!("RNS closed"))?;
        result
            .recv_timeout(timeout)
            .context("RNS request interrupted or timed out")?
    }

    pub fn next(&self) -> Result<Vec<u8>> {
        ensure!(!self.closed.load(Ordering::Acquire), "RNS closed");
        let frame = self
            .incoming
            .lock()
            .map_err(|_| anyhow!("RNS receiver stopped"))?
            .recv()
            .context("RNS closed")?;
        ensure!(!self.closed.load(Ordering::Acquire), "RNS closed");
        Ok(frame)
    }

    pub fn close(&self) {
        let mut worker = self.worker.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(thread) = worker.take() {
            self.closed.store(true, Ordering::Release);
            let _ = self.events.send(Event::Shutdown);
            let _ = thread.join();
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.close();
    }
}
