//! Huginn v1 messenger over Reticulum. Network I/O runs on blocking workers,
//! never in a UI callback. SQLite is the durable outbox and message history.
#![forbid(unsafe_code)]

mod delivery;
mod directory;
mod inbox;
mod pairing;
mod peer;
pub use pairing::TransferredProfile;
mod sync;
use huginn_rns as rns;

use anyhow::{ensure, Result};
use huginn_core::Core;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

pub struct Network {
    runtime: Arc<Runtime>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

type Callback = Arc<dyn Fn() + Send + Sync>;
struct Runtime {
    core: Arc<Core>,
    node: rns::Node,
    server: String,
    stopped: AtomicBool,
    connected: AtomicBool,
    last_poll: Mutex<Option<Instant>>,
    refresh_placements: AtomicBool,
    generation: AtomicU64,
    error: Mutex<String>,
    callback: Mutex<Option<Callback>>,
    watch: SyncSender<()>,
    send: SyncSender<()>,
    downloads: SyncSender<()>,
    sync: SyncSender<(String, Value)>,
    pairing: pairing::Pairing,
    // Both the authenticated endpoint and the transaction must match.
    acks: Mutex<HashMap<(String, String), SyncSender<bool>>>,
    pulls: Mutex<HashMap<(String, String, usize), SyncSender<Value>>>,
}

impl Network {
    /// Open an existing Reticulum file named `config`. Each running profile
    /// needs a separate directory for its device identity and routing state.
    pub fn start(core: Arc<Core>, rns_config: impl AsRef<Path>, muninn_addr: &str) -> Result<Self> {
        Self::open(core, rns_config.as_ref(), muninn_addr, false)
    }

    /// Before first login, accept only the reply to a user-initiated transfer.
    /// No account, presence or inbox subscription is published to Muninn.
    pub fn request_first_profile(
        config: &Path,
        muninn: &str,
        code: &str,
    ) -> Result<TransferredProfile> {
        let scratch = Arc::new(Core::open(":memory:", "transfer")?);
        let network = Self::open(scratch, config, muninn, true)?;
        network.request_profile(code)
    }

    fn open(
        core: Arc<Core>,
        rns_config: &Path,
        muninn_addr: &str,
        transfer_only: bool,
    ) -> Result<Self> {
        let server = rns::address(muninn_addr)?;
        let node = rns::Node::open(rns_config)?;
        core.set_peer_id(&node.address)?;
        let (watch, watch_rx) = sync_channel(1);
        let (send, send_rx) = sync_channel(1);
        let (scans, scan_rx) = sync_channel(1);
        let (downloads, download_rx) = sync_channel(1);
        let (sync, sync_rx) = sync_channel(64);
        let (jobs, jobs_rx) = sync_channel(16);
        let network = Self {
            runtime: Arc::new(Runtime {
                core,
                node,
                server,
                watch,
                send,
                downloads,
                sync,
                pairing: pairing::Pairing::default(),
                stopped: AtomicBool::new(false),
                connected: AtomicBool::new(false),
                last_poll: Mutex::default(),
                refresh_placements: AtomicBool::new(false),
                generation: AtomicU64::new(0),
                error: Mutex::default(),
                callback: Mutex::default(),
                acks: Mutex::default(),
                pulls: Mutex::default(),
            }),
            workers: Mutex::default(),
        };
        network.worker("link", move |rt| rt.dispatch(jobs))?;
        if transfer_only {
            return Ok(network);
        }
        network.worker("peer", move |rt| rt.peer_loop(jobs_rx))?;
        network.worker("watch", move |rt| rt.watch_loop(watch_rx, scans))?;
        network.worker("inbox", move |rt| rt.receive_loop(scan_rx))?;
        network.worker("outbox", move |rt| rt.send_loop(send_rx))?;
        network.worker("sync", move |rt| rt.sync_loop(sync_rx))?;
        network.worker("files", move |rt| rt.download_loop(download_rx))?;
        Ok(network)
    }
    fn worker(&self, name: &str, run: impl FnOnce(&Runtime) + Send + 'static) -> Result<()> {
        let rt = self.runtime.clone();
        let handle = thread::Builder::new()
            .name(format!("huginn-{name}"))
            .spawn(move || run(&rt))?;
        self.workers.lock().unwrap().push(handle);
        Ok(())
    }
    /// Called from a worker. Signal a repaint or enqueue a UI event here.
    pub fn set_on_change(&self, callback: impl Fn() + Send + Sync + 'static) {
        *self.runtime.callback.lock().unwrap() = Some(Arc::new(callback));
    }
    /// Request immediate reconciliation after a connectivity change or send.
    pub fn wake(&self) {
        let _ = self.runtime.watch.try_send(());
        let _ = self.runtime.send.try_send(());
        let _ = self.runtime.downloads.try_send(());
    }
    /// Wake only the relevant worker after an explicit attachment request.
    /// Saved files are pulled during private device synchronization.
    pub fn wake_download(&self, file_id: &str) {
        let rt = &self.runtime;
        if let Ok(Some(_)) = rt.core.next_saved_chunk(file_id, 0) {
            let _ = rt.sync.try_send((String::new(), Value::Null));
        } else {
            let _ = rt.downloads.try_send(());
        }
    }
    /// Only resolve exact account keys. Never send a local search term.
    /// This blocks for an RPC. Call it from a background worker.
    pub fn search(&self, peer_key: &str) -> Result<Value> {
        ensure!(!self.runtime.stopped(), "Network stopped");
        self.runtime.lookup(peer_key)
    }

    /// Acknowledge the local notification after Muninn accepts a direct
    /// recipient's signed receipt. Group and saved messages stay local.
    /// This performs blocking I/O and belongs on a worker thread.
    pub fn mark_read(&self, id: &str) -> Result<()> {
        let rt = &self.runtime;
        let message = rt.core.message(id)?;
        let chat = directory::string(&message, "chat_id")?;
        if chat != huginn_core::SAVED_MESSAGES && message["author_key"] == chat {
            let me = rt.core.me()?;
            let recipient = directory::string(&me, "peer_key")?;
            if chat != recipient {
                let receipt = rt.core.keys()?.read_receipt(recipient, id)?;
                // Direct delivery can beat registration of the sender's copy.
                // Retry only that race, never a rejection or transport error.
                let mut delays = [50, 150, 400, 800].into_iter();
                loop {
                    ensure!(!rt.stopped(), "Network stopped");
                    let reply = rt.rpc("/api/v1/chunks/read", Some(&receipt))?;
                    if reply.status == 404 {
                        if let Some(ms) = delays.next() {
                            thread::sleep(std::time::Duration::from_millis(ms));
                            continue;
                        }
                    }
                    ensure!(
                        (200..300).contains(&reply.status),
                        "Muninn status {}",
                        reply.status
                    );
                    break;
                }
            }
        }
        rt.core.ack_notification(id)?;
        Ok(())
    }

    pub fn status(&self) -> Value {
        let rt = &self.runtime;
        let last_poll_age_ms = rt
            .last_poll
            .lock()
            .unwrap()
            .map(|t| t.elapsed().as_millis());
        json!({
            "connected":rt.connected.load(Ordering::Acquire) && !rt.stopped(),
            "address":rt.node.address,"error":rt.error.lock().unwrap().as_str(),
            "generation":rt.generation.load(Ordering::Acquire),
            "last_poll_age_ms":last_poll_age_ms,
        })
    }
    pub fn stop(&self) {
        let rt = &self.runtime;
        if rt.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        self.wake();
        self.cancel_pairing();
        let _ = rt.sync.try_send((String::new(), Value::Null));
        rt.acks.lock().unwrap().clear();
        rt.pulls.lock().unwrap().clear();
        rt.node.close();
        for worker in self.workers.lock().unwrap().drain(..) {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}
impl Drop for Network {
    fn drop(&mut self) {
        self.stop()
    }
}

impl Runtime {
    fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
    fn changed(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        let callback = self.callback.lock().unwrap().clone();
        if let Some(callback) = callback {
            callback()
        }
    }
    fn presence(&self, err: Option<&anyhow::Error>) {
        let connected = err.is_none();
        if connected {
            *self.last_poll.lock().unwrap() = Some(Instant::now());
        }
        let old = self.connected.swap(connected, Ordering::AcqRel);
        let message = err.map(|e| format!("{e:#}")).unwrap_or_default();
        let mut current = self.error.lock().unwrap();
        if old != connected || message != *current {
            *current = message;
            drop(current);
            if connected {
                self.refresh_placements.store(true, Ordering::Release);
                let _ = self.sync.try_send((String::new(), Value::Null));
                let _ = self.send.try_send(());
                let _ = self.downloads.try_send(());
            }
            self.changed();
        }
    }
}
