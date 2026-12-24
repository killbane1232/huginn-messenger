//! Huginn's shared SQLite application core. The network owns the RNS identity
//! and supplies authenticated senders. Network I/O never runs under the DB lock.
use anyhow::{anyhow, bail, ensure, Context, Result};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use chrono::{DateTime, SecondsFormat, Utc};
use huginn_wire::{Envelope, KeyFile};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use uuid::Uuid;

mod account;
mod bot;
mod chats;
mod downloads;
mod groups;
mod incoming;
mod migration;
mod outgoing;
mod queue;
mod replica;

pub const SAVED_MESSAGES: &str = "__saved_messages__";
const INVITATION_PREFIX: &str = "__group_invite__:";
const FILE_TTL: i64 = 31_536_000;
const MIGRATIONS: &[(&str, &str, &str)] = include!(concat!(env!("OUT_DIR"), "/migrations.rs"));

pub struct Core {
    db: Mutex<Connection>,
    keys: KeyFile,
    bot_updates: bool,
    manual_downloads: bool,
}

impl Core {
    /// Opens a fresh or existing SQLite profile. The stored identity
    /// takes precedence over startup defaults. A corrupt key is a hard error.
    pub fn open(path: impl AsRef<Path>, username: &str) -> Result<Self> {
        let path = path.as_ref();
        if path != Path::new(":memory:") {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .mode(0o600)
                    .open(path)?;
            }
        }
        let mut db = Connection::open(path)?;
        use rusqlite::functions::FunctionFlags;
        db.create_scalar_function(
            "profile_timestamp",
            1,
            FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
            |ctx| {
                Ok(profile_timestamp(
                    ctx.get_raw(0).as_str().unwrap_or_default(),
                ))
            },
        )?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        migration::migrate(&tx)?;
        let keys = account::initialize(&tx, username)?;
        queue::expire(&tx)?;
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_pending_priority
                ON pending_chunks(sender_id,persist,created_at,file_id,chunk_index) WHERE placed=0;
             CREATE INDEX IF NOT EXISTS idx_stored_peer_key ON stored_peers(peer_id);",
        )?;
        tx.commit()?;
        // RNS endpoints aren't permanent peer keys. They are discovered anew
        // after restart and must never overwrite stored_peers.peer_id.
        db.execute_batch(
            "CREATE TEMP TABLE routes (
                peer_key TEXT PRIMARY KEY, device TEXT NOT NULL, ids TEXT NOT NULL,
                ttl INTEGER NOT NULL, seen INTEGER NOT NULL
             );",
        )?;
        Ok(Self {
            db: Mutex::new(db),
            keys,
            bot_updates: false,
            manual_downloads: false,
        })
    }

    fn db(&self) -> Result<MutexGuard<'_, Connection>> {
        self.db
            .lock()
            .map_err(|_| anyhow!("database lock poisoned"))
    }

    fn write<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let mut db = self.db()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let value = f(&tx)?;
        tx.commit()?;
        Ok(value)
    }

    /// Private signing material is for the in-process transport only.
    pub fn keys(&self) -> Result<KeyFile> {
        Ok(self.keys.clone())
    }
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    let v = text(value, key);
    ensure!(!v.trim().is_empty() && !v.contains('\0'), "invalid {key}");
    Ok(v)
}

fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true)
}
// Older profiles store timestamps as strings including the numeric
// time zone and sometimes the local monotonic clock. Strip only extra
// annotations; assuming UTC here extends or shortens the chunk lease.
fn profile_timestamp(raw: &str) -> Option<String> {
    if DateTime::parse_from_rfc3339(raw).is_ok() {
        return Some(raw.to_owned());
    }
    let mut parts = raw.split_ascii_whitespace();
    let date = parts.next()?;
    let time = parts.next()?;
    let offset = parts.next().unwrap_or("+0000");
    let instant = DateTime::parse_from_str(
        &format!("{date} {time} {offset}"),
        "%Y-%m-%d %H:%M:%S%.f %z",
    )
    .ok()?;
    Some(instant.to_rfc3339_opts(SecondsFormat::AutoSi, true))
}
fn micros() -> i64 {
    Utc::now().timestamp_micros()
}
fn timestamp(raw: &str) -> Result<i64> {
    Ok(DateTime::parse_from_rfc3339(raw)?.timestamp_micros())
}
fn id() -> String {
    Uuid::new_v4().to_string()
}
fn ok() -> Value {
    json!({"ok":true})
}
fn parse(raw: String) -> Result<Value> {
    Ok(serde_json::from_str(&raw)?)
}
fn remove(value: &mut Value, key: &str) {
    if let Some(map) = value.as_object_mut() {
        map.remove(key);
    }
}

fn collect_values<P: rusqlite::Params>(db: &Connection, sql: &str, values: P) -> Result<Value> {
    let mut statement = db.prepare(sql)?;
    let rows = statement.query_map(values, |row| row.get::<_, String>(0))?;
    Ok(Value::Array(
        rows.map(|r| parse(r?)).collect::<Result<_>>()?,
    ))
}
