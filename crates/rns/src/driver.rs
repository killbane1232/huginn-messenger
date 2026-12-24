//! Own the RNS driver on one thread. Never await requests from callbacks
//! (callbacks run on the library's event loop). Each destination has one
//! outstanding request, since send_request_with_options returns no request ID.

use std::{
    collections::{HashMap, VecDeque},
    sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender},
    time::{Duration, Instant},
};

use anyhow::{anyhow, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use rns_crypto::identity::Identity;
use rns_net::{
    AnnouncedIdentity, Callbacks, DestHash, Destination, LinkId, RequestFailure, RnsNode,
    TeardownReason,
};
use serde::Deserialize;

use crate::{frame, MAX_PAYLOAD, MAX_WIRE};

pub(super) struct Job {
    pub path: String,
    pub data: Vec<u8>,
    pub deadline: Instant,
    pub reply: SyncSender<Result<Vec<u8>>>,
}

pub(super) enum Event {
    Call(DestHash, Job),
    Path(DestHash),
    Connected(LinkId),
    Failure(LinkId),
    Response(LinkId, Vec<u8>),
    Notification(LinkId, Vec<u8>),
    Shutdown,
}

pub(super) struct Listener(pub Sender<Event>);

impl Callbacks for Listener {
    fn on_announce(&mut self, announced: AnnouncedIdentity) {
        let _ = self.0.send(Event::Path(announced.dest_hash));
    }

    fn on_path_updated(&mut self, dest: DestHash, _: u8) {
        let _ = self.0.send(Event::Path(dest));
    }

    fn on_link_established(&mut self, id: LinkId, _: DestHash, _: f64, initiator: bool) {
        if initiator {
            let _ = self.0.send(Event::Connected(id));
        }
    }

    fn on_link_closed(&mut self, id: LinkId, _: Option<TeardownReason>) {
        let _ = self.0.send(Event::Failure(id));
    }

    fn on_response(&mut self, id: LinkId, _: [u8; 16], data: Vec<u8>) {
        let _ = self.0.send(Event::Response(id, data));
    }

    fn on_request_failed(&mut self, id: LinkId, _: [u8; 16], _: RequestFailure) {
        let _ = self.0.send(Event::Failure(id));
    }

    fn on_link_data(&mut self, id: LinkId, _: u8, data: Vec<u8>) {
        if data.len() <= 128 {
            let _ = self.0.send(Event::Notification(id, data));
        }
    }
}

fn response(raw: &[u8]) -> Result<Vec<u8>> {
    #[derive(Deserialize)]
    struct Response {
        #[serde(default)]
        data: String,
        #[serde(default)]
        error: String,
    }
    ensure!(raw.len() <= MAX_WIRE, "RNS response too large");
    let r: Response =
        serde_json::from_slice(crate::decode_bin(raw).context("invalid RNS response data")?)?;
    ensure!(r.error.is_empty(), "RNS remote error: {}", r.error);
    let data = STANDARD.decode(r.data)?;
    ensure!(data.len() <= MAX_PAYLOAD, "RNS payload too large");
    Ok(data)
}

#[derive(Default)]
struct Session {
    queue: VecDeque<Job>,
    path_requested: bool,
    link: Option<LinkId>,
    identified: bool,
    waiting: bool,
}

impl Session {
    fn finish(&mut self, result: Result<Vec<u8>>) {
        if let Some(job) = self.queue.pop_front() {
            let _ = job.reply.try_send(result);
        }
        self.waiting = false;
    }

    fn fail(&mut self, node: &RnsNode, error: anyhow::Error) {
        if let Some(link) = self.link.take() {
            let _ = node.teardown_link(link.0);
        }
        self.identified = false;
        self.path_requested = false;
        self.finish(Err(error));
    }

    fn advance(&mut self, node: &RnsNode, target: DestHash) -> Result<()> {
        let Some(job) = self.queue.front() else {
            return Ok(());
        };
        let remaining = job
            .deadline
            .checked_duration_since(Instant::now())
            .context("RNS timeout")?;
        if self.waiting {
            return Ok(());
        }
        if let Some(link) = self.link {
            if self.identified {
                node.send_request_with_options(
                    link.0,
                    &job.path,
                    &job.data,
                    Some(MAX_WIRE),
                    Some(remaining.as_secs_f64()),
                )?;
                self.waiting = true;
            }
            return Ok(());
        }

        if node.has_path(&target)? {
            if let Some(remote) = node.recall_identity(&target)? {
                self.link = Some(LinkId(
                    node.create_link(target.0, remote.public_key[32..].try_into()?)?,
                ));
                return Ok(());
            }
        }
        if !self.path_requested {
            node.request_path(&target)?;
            self.path_requested = true;
        }
        Ok(())
    }
}

pub(super) struct Driver {
    node: RnsNode,
    identity: Identity,
    sessions: HashMap<DestHash, Session>,
    frames: SyncSender<Vec<u8>>,
}

impl Driver {
    fn handle(&mut self, event: Event) {
        let target = match &event {
            Event::Call(dest, _) | Event::Path(dest) => *dest,
            Event::Connected(link)
            | Event::Failure(link)
            | Event::Response(link, _)
            | Event::Notification(link, _) => {
                let Some((&dest, _)) = self.sessions.iter().find(|(_, s)| s.link == Some(*link))
                else {
                    return;
                };
                dest
            }
            Event::Shutdown => return,
        };
        if let Event::Call(_, job) = event {
            let session = self.sessions.entry(target).or_default();
            if session.queue.len() >= 32 {
                let _ = job.reply.try_send(Err(anyhow!("RNS queue full")));
                return;
            }
            session.queue.push_back(job);
        } else if let Some(session) = self.sessions.get_mut(&target) {
            match event {
                Event::Connected(id) => {
                    let identified = self
                        .identity
                        .get_private_key()
                        .is_some_and(|key| self.node.identify_on_link(id.0, key).is_ok());
                    if identified {
                        session.identified = true;
                    } else {
                        session.fail(&self.node, anyhow!("RNS identification failed"));
                    }
                }
                Event::Response(_, bytes) if session.waiting => session.finish(response(&bytes)),
                Event::Failure(_) => session.fail(&self.node, anyhow!("RNS link lost")),
                Event::Notification(_, data) if session.identified => {
                    let _ = self.frames.try_send(frame(1, target, &data));
                }
                _ => {}
            }
        } else {
            return;
        }
        self.advance(target);
    }

    fn advance(&mut self, target: DestHash) {
        if let Some(session) = self.sessions.get_mut(&target) {
            while let Err(e) = session.advance(&self.node, target) {
                session.fail(&self.node, e);
            }
            if session.queue.is_empty() && session.link.is_none() {
                self.sessions.remove(&target);
            }
        }
    }

    pub fn run(
        node: RnsNode,
        identity: Identity,
        destination: Destination,
        rx: Receiver<Event>,
        frames: SyncSender<Vec<u8>>,
    ) {
        let mut driver = Self {
            node,
            identity,
            sessions: HashMap::new(),
            frames,
        };
        let mut next_announcement = Instant::now() + Duration::from_secs(1);
        loop {
            let now = Instant::now();
            if now >= next_announcement {
                let _ = driver
                    .node
                    .announce_queued(&destination, &driver.identity, None);
                next_announcement = now + Duration::from_secs(30);
            }
            let mut deadline = next_announcement;
            let mut expired = Vec::new();
            for (&dest, session) in &driver.sessions {
                if let Some(job) = session.queue.front() {
                    if job.deadline <= now {
                        expired.push(dest);
                    } else {
                        deadline = deadline.min(job.deadline);
                    }
                }
            }
            if !expired.is_empty() {
                for dest in expired {
                    driver.advance(dest);
                }
                continue;
            }
            match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(Event::Shutdown) | Err(RecvTimeoutError::Disconnected) => break,
                Err(RecvTimeoutError::Timeout) => continue,
                Ok(event) => driver.handle(event),
            }
        }
        driver.sessions.clear();
        driver.node.shutdown();
    }
}
