//! JSON-lines desktop client. No TCP control listener or UI is required.
#![forbid(unsafe_code)]

mod options;
mod stdio;

use anyhow::{Context, Result};
use huginn_core::Core;
use huginn_network::Network;
use std::collections::HashSet;
use std::io;
use std::sync::Arc;

struct Client {
    core: Arc<Core>,
    network: Option<Arc<Network>>,
}

impl Client {
    fn open(options: options::Options) -> Result<Self> {
        let core = Arc::new(Core::open(options.db, &options.username)?);
        if options.settings != serde_json::json!({}) {
            core.save_config(&options.settings)?;
        }
        let Some((server, path)) = options.connection else {
            return Ok(Self {
                core,
                network: None,
            });
        };
        // A prior human-facing session may have invitations awaiting a decision.
        // Auto-accept only invitations arriving during this session.
        let existing = pending(&core)?;
        let network = Arc::new(Network::start(core.clone(), path, &server)?);
        if options.auto_accept {
            let weak = Arc::downgrade(&network);
            let db = core.clone();
            let accept = move || {
                let Some(net) = weak.upgrade() else { return };
                match pending(&db) {
                    Ok(list) => {
                        for uid in list.difference(&existing) {
                            match db.respond_invitation(uid, true) {
                                Ok(_) => net.wake(),
                                Err(err) => eprintln!("group invitation: {err}"),
                            }
                        }
                    }
                    Err(err) => eprintln!("reading invitations: {err}"),
                }
            };
            network.set_on_change(accept.clone());
            accept();
        }
        Ok(Self {
            core,
            network: Some(network),
        })
    }

    fn wake(&self) {
        if let Some(network) = &self.network {
            network.wake();
        }
    }

    fn resolve_recipient(&self, to: &str) -> Result<()> {
        if let Some(net) = &self.network {
            if to.contains(':')
                && self.core.me()?["peer_key"] != to
                && self.core.peer(to)?.is_null()
            {
                // Core retains an unsuccessful send (with its ID) if the exact
                // key cannot be resolved. Local text searches never use RNS.
                let _ = net.search(to);
            }
        }
        Ok(())
    }
}

fn pending(core: &Core) -> Result<HashSet<String>> {
    let list = core.invitations()?;
    Ok(list
        .as_array()
        .context("missing invitations")?
        .iter()
        .filter_map(|m| m["msg_id"].as_str().map(str::to_owned))
        .collect())
}

fn main() -> Result<()> {
    let Some(options) = options::parse()? else {
        return Ok(());
    };
    let client = Client::open(options)?;
    let result = stdio::serve(&client, io::stdin().lock(), io::stdout().lock());
    if let Some(net) = client.network {
        net.stop();
    }
    result
}
