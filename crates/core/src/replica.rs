//! Version 1 snapshots and incremental synchronization for authenticated
//! devices of one account. Snapshots contain private group identities. Only
//! send them over the authorized device link; never pass them to the UI.
use super::*;
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use std::io::{Read, Write};

const MAX_RAW: u64 = 256 << 20;
const MAX_COMPRESSED: usize = 4096 * 32768;

fn pack(v: &Value) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    let payload = serde_json::to_vec(v)?;
    ensure!(payload.len() as u64 <= MAX_RAW, "snapshot too large");
    encoder.write_all(&payload)?;
    let bytes = encoder.finish()?;
    ensure!(
        bytes.len() <= MAX_COMPRESSED,
        "compressed snapshot too large"
    );
    Ok(bytes)
}

fn unpack(bytes: &[u8]) -> Result<Value> {
    ensure!(
        bytes.len() <= MAX_COMPRESSED,
        "compressed snapshot too large"
    );
    let mut raw = Vec::new();
    GzDecoder::new(bytes)
        .take(MAX_RAW + 1)
        .read_to_end(&mut raw)?;
    ensure!(raw.len() as u64 <= MAX_RAW, "snapshot too large");
    let parsed: Value = serde_json::from_slice(&raw)?;
    ensure!(parsed["version"] == 1, "unsupported snapshot version");
    Ok(parsed)
}

fn array<'a>(v: &'a Value, k: &str) -> Result<&'a [Value]> {
    if v[k].is_null() {
        return Ok(&[]);
    }
    Ok(v[k].as_array().context("malformed snapshot list")?)
}

fn clean_message(msg: &mut Value, device: &str) -> Result<()> {
    for k in ["delivery_status", "delivery_updated_at", "ttl_seconds"] {
        remove(msg, k);
    }
    if let Some(raw) = text(msg, "text").strip_prefix(INVITATION_PREFIX) {
        let receipt = match groups::parse_invite(raw) {
            Ok(group) => groups::receipt(&group, "sent"),
            Err(_) => groups::receipt(&Value::Null, "invalid"),
        };
        msg["text"] = receipt["name"].clone();
        msg["group_invitation"] = receipt;
    }
    if let Some(files) = msg.get_mut("files").filter(|v| !v.is_null()) {
        for f in files.as_array_mut().context("invalid files")? {
            required(f, "file_id")?;
            remove(f, "file_path");
            if !device.is_empty() {
                f["source_peer_id"] = json!(device);
            }
        }
    }
    Ok(())
}

fn export(db: &Connection, from: i64, until: i64, device: &str, full: bool) -> Result<Value> {
    let mut stmt=db.prepare(
        "SELECT message_uid,login,sender_login,chat_id,CAST(data AS TEXT),CAST(created_at AS INTEGER)
         FROM messages WHERE state_updated_at BETWEEN ? AND ?
           AND coalesce(json_extract(data,'$.send_error'),'')=''
           AND coalesce(json_extract(data,'$.group_invitation.status'),'')<>'pending'
         ORDER BY state_updated_at,message_uid")?;
    let mut rows = stmt.query([from, until])?;
    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        let mut m = parse(row.get(4)?)?;
        clean_message(&mut m, device)?;
        messages.push(json!({
            "message_uid":row.get::<_,String>(0)?,"login":row.get::<_,String>(1)?,
            "sender_login":row.get::<_,String>(2)?,"chat_id":row.get::<_,String>(3)?,
            "data":STANDARD.encode(serde_json::to_vec(&m)?),"created_at":row.get::<_,i64>(5)?
        }));
    }
    let names = collect_values(
        db,
        "SELECT json_object('peer_key',peer_key,'name',name,'updated_at',updated_at)
         FROM peer_names WHERE state_updated_at BETWEEN ? AND ? ORDER BY peer_key",
        [from, until],
    )?;
    let groups=collect_values(db,
        "SELECT json_object('uid',uid,'name',name,'sign_private',sign_private,'sign_public',sign_public,
         'enc_private',enc_private,'enc_public',enc_public,'created_at',
         profile_timestamp(created_at))
         FROM group_chats WHERE state_updated_at BETWEEN ? AND ? ORDER BY uid",[from,until])?;
    let mut snapshot = json!({"version":1,"messages":messages,"peer_names":names,"groups":groups});
    if full {
        snapshot["peers"]=collect_values(db,
            "SELECT json_object('login',login,'peer_id',peer_id,'encryption_key',encryption_key,
             'signature_key',signature_key,'is_fake',json(CASE is_fake WHEN 1 THEN 'true' ELSE 'false' END),
             'last_seen',profile_timestamp(last_seen))
             FROM stored_peers ORDER BY login,signature_key",[])?;
    } else {
        snapshot["checkpoint"] = json!(until);
    }
    Ok(snapshot)
}

fn import_message(db: &Connection, record: &Value, device: &str) -> Result<bool> {
    let uid = required(record, "message_uid")?;
    let login = required(record, "login")?;
    let sender = required(record, "sender_login")?;
    let chat = required(record, "chat_id")?;
    let mut m: Value = serde_json::from_slice(&STANDARD.decode(required(record, "data")?)?)?;
    ensure!(
        m["msg_id"] == uid
            && m["from"] == sender
            && (text(&m, "chat_id").is_empty() || m["chat_id"] == chat),
        "inconsistent message"
    );
    if !text(&m, "send_error").is_empty() || m["group_invitation"]["status"] == "pending" {
        return Ok(false);
    }
    m["chat_id"] = json!(chat);
    clean_message(&mut m, device)?;
    let mut current = chats::find(db, uid)?;
    if current.is_null() {
        let inserted = chats::insert(db, login, &m)?;
        if inserted {
            incoming::merge_edits(db, uid)?;
            if m["files"].is_array() {
                downloads::track(db, uid)?;
            }
        }
        return Ok(inserted);
    }
    if current["from"] != sender
        || current["chat_id"] != chat
        || current["author_key"] != m["author_key"]
    {
        return Ok(false);
    }
    if !current["group_invitation"].is_null() {
        let before = &current["group_invitation"];
        let after = &m["group_invitation"];
        let decision = text(after, "status");
        if before["status"] != "pending"
            || before["uid"] != after["uid"]
            || before["name"] != after["name"]
            || !matches!(decision, "accepted" | "declined")
        {
            return Ok(false);
        }
        current["group_invitation"]["status"] = json!(decision);
        current["revision"] = json!(1);
        current["revision_id"] = json!(id());
        db.execute(
            "DELETE FROM pending_group_invitations WHERE message_uid=?",
            [uid],
        )?;
        db.execute("DELETE FROM notification_inbox WHERE message_uid=?", [uid])?;
    } else {
        if incoming::version(&m) <= incoming::version(&current)
            || !current["callback_query"].is_null()
            || !m["group_invitation"].is_null()
        {
            return Ok(false);
        }
        incoming::merge_edit_fields(&mut current, &m);
    }
    chats::update(db, &current)?;
    Ok(true)
}

fn apply(db: &Connection, snapshot: &Value, device: &str, full: bool) -> Result<usize> {
    let mut changed = 0usize;
    for group in array(snapshot, "groups")? {
        let mut g = groups::parse_invite(&group.to_string())?;
        if timestamp(text(group, "created_at")).is_ok() {
            g["created_at"] = group["created_at"].clone();
        }
        changed += usize::from(groups::merge(db, &g)?);
    }
    for p in array(snapshot, "peer_names")? {
        let key = required(p, "peer_key")?;
        let name = p["name"].as_str().context("missing contact name")?;
        let at = p["updated_at"].as_i64().context("invalid name revision")?;
        ensure!(
            at > 0 && key.contains(':') && name.chars().count() <= 128,
            "invalid contact"
        );
        changed += db.execute(
            "INSERT INTO peer_names(peer_key,name,updated_at,state_updated_at) VALUES (?,?,?,?)
             ON CONFLICT(peer_key) DO UPDATE SET name=excluded.name,updated_at=excluded.updated_at,
                state_updated_at=excluded.state_updated_at
             WHERE (excluded.updated_at,excluded.name)>(peer_names.updated_at,peer_names.name)",
            params![key, name, at, micros()],
        )?;
    }
    for m in array(snapshot, "messages")? {
        changed += usize::from(import_message(db, m, device)?);
    }
    if full {
        for p in array(snapshot, "peers")? {
            let login = required(p, "login")?;
            let key = required(p, "peer_id")?;
            let fake = p["is_fake"] == true;
            let sign = required(p, "signature_key")?;
            ensure!(
                fake || key == format!("{login}:{sign}"),
                "invalid contact key"
            );
            let last_seen = required(p, "last_seen")?;
            timestamp(last_seen)?;
            changed+=db.execute(
                "INSERT INTO stored_peers(login,peer_id,encryption_key,signature_key,last_seen,is_fake)
                 VALUES (?,?,?,?,?,?) ON CONFLICT(login,signature_key) DO UPDATE SET
                 peer_id=excluded.peer_id,encryption_key=excluded.encryption_key,last_seen=excluded.last_seen,
                 is_fake=excluded.is_fake WHERE julianday(excluded.last_seen)>julianday(profile_timestamp(stored_peers.last_seen))",
                 params![login,key,text(p,"encryption_key"),sign,last_seen,fake])?;
        }
    }
    Ok(changed)
}

// This order preserves dependent rows across deletion triggers.
// A profile archive never contains the user's account private key.
const PROFILE_TABLES: &[&str] = &[
    "notification_inbox",
    "pending_group_invitations",
    "deleted_messages",
    "pending_message_edits",
    "saved_message_files",
    "messages",
    "hidden_chats",
    "group_chats",
    "stored_peers",
    "peer_names",
    "message_transport_receipts",
    "file_downloads",
    "download_details",
    "last_check",
    "last_state_check",
    "failed_chunks",
    "chunks",
    "pending_chunks",
];

fn switch(db: &Connection, old: &str, new: &str) -> Result<()> {
    if old == new {
        return Ok(());
    }
    let mut columns = Vec::new();
    for &table in PROFILE_TABLES {
        let statement = db.prepare(&format!("SELECT * FROM {table} LIMIT 0"))?;
        let cols = statement
            .column_names()
            .map(|name| format!("\"{}\"", name.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(",");
        db.execute(
            &format!("INSERT INTO inactive_{table}(account,{cols}) SELECT ?,{cols} FROM {table}"),
            [old],
        )?;
        columns.push(cols);
    }
    for &table in PROFILE_TABLES {
        db.execute(&format!("DELETE FROM {table}"), [])?;
    }
    for (&table, cols) in PROFILE_TABLES.iter().zip(columns) {
        db.execute(&format!("INSERT INTO {table}({cols}) SELECT {cols} FROM inactive_{table} WHERE account=? ORDER BY rowid"),[new])?;
        db.execute(
            &format!("DELETE FROM inactive_{table} WHERE account=?"),
            [new],
        )?;
    }
    db.execute("DELETE FROM routes", [])?;
    Ok(())
}

impl Core {
    pub fn snapshot_hash(data: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(data))
    }

    /// The caller must have authenticated the device transfer separately.
    pub fn export_snapshot(&self) -> Result<Vec<u8>> {
        let data = {
            let db = self.db()?;
            export(&db, 0, i64::MAX, text(&self.profile(&db)?, "peer_id"), true)?
        };
        pack(&data)
    }

    /// Exclusive ownership requires stopping the old transport before import.
    /// Key replacement, profile selection and data import commit together.
    pub fn import_profile(
        &mut self,
        expected_account: &str,
        keys: KeyFile,
        snapshot: &[u8],
    ) -> Result<Value> {
        keys.validate()?;
        let (login, sign) = expected_account
            .split_once(':')
            .context("invalid account key")?;
        ensure!(
            account::valid_name(login) && keys.sign_public == sign,
            "unexpected account"
        );
        let decoded = if snapshot.is_empty() {
            json!({"version":1})
        } else {
            unpack(snapshot)?
        };
        ensure!(
            decoded.get("checkpoint").is_none(),
            "expected a full profile"
        );
        let modified = self.write(|db| {
            switch(db, &self.keys.sign_public, sign)?;
            let n = apply(db, &decoded, "", true)?;
            account::put(db, "username", login)?;
            account::put(db, "crypto_keys", &serde_json::to_string(&keys)?)?;
            queue::expire(db)?;
            Ok(n)
        })?;
        self.keys = keys;
        Ok(json!({"ok":true,"changed":modified}))
    }

    pub fn export_state(&self, peer_id: &str, account: &str) -> Result<(i64, Vec<u8>)> {
        let (checkpoint, data) = {
            let db = self.db()?;
            let me = self.profile(&db)?;
            ensure!(
                me["peer_key"] == account && !peer_id.is_empty() && peer_id != text(&me, "peer_id"),
                "invalid replica"
            );
            let since: i64 = db
                .query_row(
                    "SELECT last_check_datetime FROM last_state_check WHERE peer_id=?",
                    [peer_id],
                    |r| r.get(0),
                )
                .optional()?
                .unwrap_or_default();
            let checkpoint = micros();
            ensure!(checkpoint >= since, "clock behind previous checkpoint");
            (
                checkpoint,
                export(&db, since, checkpoint, text(&me, "peer_id"), false)?,
            )
        };
        Ok((checkpoint, pack(&data)?))
    }

    pub fn acknowledge_state(&self, peer_id: &str, checkpoint: i64) -> Result<()> {
        ensure!(!peer_id.is_empty() && checkpoint > 0, "invalid checkpoint");
        self.db()?.execute(
            "INSERT INTO last_state_check(peer_id,last_check_datetime) VALUES (?,?)
            ON CONFLICT(peer_id) DO UPDATE SET last_check_datetime=max(last_check_datetime,excluded.last_check_datetime)",
            params![peer_id,checkpoint])?;
        Ok(())
    }

    pub fn import_state(
        &self,
        peer_id: &str,
        account: &str,
        checkpoint: i64,
        compressed: &[u8],
    ) -> Result<usize> {
        let snapshot = unpack(compressed)?;
        ensure!(
            checkpoint > 0 && snapshot["checkpoint"] == checkpoint,
            "checkpoint mismatch"
        );
        self.write(|db| {
            let me = self.profile(db)?;
            ensure!(
                me["peer_key"] == account && !peer_id.is_empty() && peer_id != text(&me, "peer_id"),
                "invalid replica"
            );
            apply(db, &snapshot, peer_id, false)
        })
    }
}

impl Core {
    pub fn pending_saved_files(&self) -> Result<Value> {
        collect_values(&*self.db()?,&format!("SELECT json_object('file_id',d.file_id,'total_chunks',d.total_chunks)
            FROM file_downloads d JOIN saved_message_files s USING(file_id)
            WHERE cancelled_at IS NULL AND stopped_at IS NULL AND completed_at IS NULL AND expires_at>unixepoch()
            AND (?1 IS NULL OR EXISTS(SELECT 1 FROM config_values WHERE name=?1||d.file_id AND value=d.expires_at))
            AND d.total_chunks>0 AND EXISTS(SELECT 1 FROM attachment_refs a WHERE a.file_id=d.file_id)
            AND (SELECT count(*) FROM chunks WHERE file_id=d.file_id AND chunk_index BETWEEN 0 AND d.total_chunks-1
                AND {}+ttl_seconds>unixepoch())<d.total_chunks ORDER BY d.first_seen_at",queue::START),[self.download_scope()])
    }

    /// Walk a private download's gaps in order. Never read or decrypt pieces
    /// already on this device. Recheck cancellation before each network pull.
    pub fn next_saved_chunk(&self, uid: &str, from: usize) -> Result<Option<usize>> {
        let db = self.db()?;
        let total: Option<i64> = db.prepare_cached(
            "SELECT d.total_chunks FROM file_downloads d JOIN saved_message_files s USING(file_id)
             WHERE d.file_id=? AND d.cancelled_at IS NULL AND d.stopped_at IS NULL
             AND d.completed_at IS NULL AND d.expires_at>unixepoch()
             AND (?2 IS NULL OR EXISTS(SELECT 1 FROM config_values WHERE name=?2||d.file_id AND value=d.expires_at))
             AND EXISTS (SELECT 1 FROM attachment_refs a WHERE a.file_id=d.file_id)",
        )?.query_row(params![uid, self.download_scope()], |r|r.get(0)).optional()?;
        let Some(total) = total else { return Ok(None) };
        let mut next = i64::try_from(from)?;
        let mut statement = db.prepare_cached(&format!(
            "SELECT chunk_index FROM chunks WHERE file_id=?1
             AND chunk_index BETWEEN ?2 AND ?3-1 AND {}+ttl_seconds>unixepoch()
             ORDER BY chunk_index",
            queue::START
        ))?;
        let mut rows = statement.query(params![uid, next, total])?;
        while let Some(row) = rows.next()? {
            if row.get::<_, i64>(0)? != next {
                break;
            }
            next += 1;
        }
        Ok((next < total).then_some(usize::try_from(next)?))
    }

    /// The transport supplies a fresh, authorized device's response. Verify
    /// the account signature independently before accepting a saved payload.
    pub fn store_replica_chunk(
        &self,
        uid: &str,
        index: usize,
        bytes: &[u8],
        ttl: i64,
    ) -> Result<()> {
        let env = Envelope::from_bytes(bytes)?;
        ensure!(
            ttl > 0
                && env.message_id == uid
                && index == env.chunk_index
                && env.recipient_id.is_empty()
                && env.ephemeral_key.is_empty(),
            "wrong saved chunk"
        );
        env.verify(&self.keys.sign_public)?;
        self.write(|db| {
            let exists:bool=db.query_row(
                "SELECT EXISTS(SELECT 1 FROM saved_message_files s JOIN file_downloads d USING(file_id)
                 JOIN attachment_refs a USING(file_id)
                 WHERE s.file_id=? AND d.total_chunks=? AND d.cancelled_at IS NULL AND d.stopped_at IS NULL
                 AND (?3 IS NULL OR EXISTS(SELECT 1 FROM config_values WHERE name=?3||d.file_id AND value=d.expires_at))
                 AND d.completed_at IS NULL AND d.expires_at>unixepoch())",
                params![uid,i64::try_from(env.total_chunks)?, self.download_scope()],|r|r.get(0))?;
            ensure!(exists,"inactive saved attachment");
            db.execute("INSERT INTO chunks(file_id,chunk_index,data,created_at,ttl_seconds)
                VALUES (?,?,?,?,?) ON CONFLICT(file_id,chunk_index) DO NOTHING",
                params![uid,i64::try_from(index)?,bytes,now(),ttl.min(FILE_TTL)])?;
            Ok(())
        })
    }
}
