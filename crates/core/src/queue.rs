use super::*;

// Older profiles may contain 'YYYY-MM-DD hh:mm:ss.nnn +0000 UTC'.
// Never restart the lease just because the date isn't RFC3339.
pub(super) const START: &str =
    "coalesce(unixepoch(created_at),unixepoch(profile_timestamp(created_at)))";

pub(super) fn expire(db: &Connection) -> Result<()> {
    db.execute(&format!("UPDATE messages SET data=CAST(json_set(data,
        '$.delivery_status','expired_unconfirmed','$.send_error','delivery_unconfirmed',
        '$.delivery_updated_at',max(?,coalesce(json_extract(data,'$.delivery_updated_at'),0)+1)) AS BLOB)
        WHERE message_uid IN (SELECT file_id FROM pending_chunks WHERE placed=0 AND persist=0 AND {START}+ttl_seconds<=unixepoch())
        AND json_valid(data) AND coalesce(json_extract(data,'$.delivery_status'),'queued') IN ('queued','registered')
        AND coalesce(json_extract(data,'$.send_error'),'')=''"),[micros()])?;
    for table in ["pending_chunks", "chunks"] {
        db.execute(
            &format!(
                "DELETE FROM {table} WHERE ttl_seconds>0 AND {START}+ttl_seconds<=unixepoch()"
            ),
            [],
        )?;
    }
    Ok(())
}

impl Core {
    pub(super) fn queue_chunk(
        &self,
        db: &Connection,
        e: &Envelope,
        sender: &str,
        recipient: Option<&str>,
        ttl: i64,
    ) -> Result<()> {
        let bytes = e.to_bytes()?;
        let created = now();
        db.prepare_cached(
            "INSERT INTO chunks(file_id,chunk_index,data,created_at,ttl_seconds) VALUES(?,?,?,?,?)",
        )?
        .execute(params![
            e.message_id,
            i64::try_from(e.chunk_index)?,
            bytes,
            created,
            ttl
        ])?;
        if let Some(recipient) = recipient {
            let (hash, sig) = e.registration(&self.keys)?;
            db.prepare_cached("INSERT INTO pending_chunks(file_id,chunk_index,recipient_id,sender_id,data,hash,signature,created_at,placed,ttl_seconds,persist)
                VALUES (?,?,?,?,?,?,?,?,0,?,?)")?.execute(params![e.message_id,i64::try_from(e.chunk_index)?,recipient,sender,bytes,hash,sig,created,ttl,recipient.is_empty()])?;
        }
        Ok(())
    }

    pub fn outbox(&self, limit: usize) -> Result<Value> {
        self.outbox_page(limit, 0)
    }

    pub fn outbox_page(&self, limit: usize, offset: usize) -> Result<Value> {
        let db = self.db()?;
        let me = self.profile(&db)?;
        // Prioritize chat envelopes over persistent attachment pieces. One
        // large upload must not delay every independent text conversation.
        let mut stmt = db.prepare(&format!(
            "SELECT file_id,chunk_index,recipient_id,sender_id,data,hash,signature,profile_timestamp(created_at),
            min(ttl_seconds,{START}+ttl_seconds-unixepoch()),persist
            FROM pending_chunks WHERE placed=0 AND sender_id=? AND {START}+ttl_seconds>unixepoch()
            ORDER BY persist,created_at,file_id,chunk_index LIMIT ? OFFSET ?"
        ))?;
        let rows=stmt.query_map(params![text(&me,"peer_key"),i64::try_from(limit)?,i64::try_from(offset)?],|r|{
            let data=r.get_ref(4)?.as_blob()?;
            Ok(json!({"file_id":r.get::<_,String>(0)?,"chunk_index":r.get::<_,i64>(1)?,"recipient_id":r.get::<_,String>(2)?,
                "sender_id":r.get::<_,String>(3)?,"data":STANDARD.encode(data),"hash":r.get::<_,String>(5)?,"signature":r.get::<_,String>(6)?,
                "created_at":r.get::<_,String>(7)?,"ttl_seconds":r.get::<_,i64>(8)?,"persist":r.get::<_,bool>(9)?,"placed":false}))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Value::Array(rows))
    }

    pub fn expire_chunks(&self) -> Result<Value> {
        self.write(|db| {
            expire(db)?;
            Ok(ok())
        })
    }

    pub fn mark_sent(&self, uid: &str) -> Result<Value> {
        self.write(|db| {
            let mut m = chats::find(db, uid)?;
            if m["delivery_status"] == "queued" && m["author_key"] == self.profile(db)?["peer_key"]
            {
                m["delivery_status"] = json!("registered");
                m["delivery_updated_at"] = json!(micros());
                chats::update(db, &m)?;
            }
            Ok(m)
        })
    }

    pub fn mark_registered_checked(&self, uid: &str, index: usize, hash: &str) -> Result<Value> {
        self.write(|db| {
            let verified:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM pending_chunks WHERE file_id=? AND chunk_index=? AND hash=? AND sender_id=?)",params![uid,i64::try_from(index)?,hash,text(&self.profile(db)?,"peer_key")],|r|r.get(0))?;
            ensure!(verified,"stale registration");
            db.execute("UPDATE messages SET data=CAST(json_set(data,'$.delivery_status','registered','$.delivery_updated_at',?) AS BLOB)
                WHERE message_uid=? AND json_extract(data,'$.delivery_status')='queued'",params![micros(),uid])?;
            Ok(ok())
        })
    }

    pub fn mark_placed(&self, uid: &str, index: usize) -> Result<Value> {
        self.place(uid, index, None)
    }

    pub fn mark_placed_checked(&self, uid: &str, index: usize, hash: &str) -> Result<Value> {
        ensure!(!hash.is_empty(), "missing ACK hash");
        self.place(uid, index, Some(hash))
    }

    fn place(&self, uid: &str, index: usize, hash: Option<&str>) -> Result<Value> {
        self.write(|db| {
            let me=self.profile(db)?;
            let changed=db.execute("UPDATE pending_chunks SET placed=1 WHERE file_id=?1 AND chunk_index=?2 AND sender_id=?3 AND (?4 IS NULL OR hash=?4)",
                params![uid,i64::try_from(index)?,text(&me,"peer_key"),hash])?;
            ensure!(changed==1,"stale placement");
            let remaining:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM pending_chunks WHERE file_id=? AND placed=0)",[uid],|r|r.get(0))?;
            if !remaining {
                db.execute("UPDATE messages SET data=CAST(json_set(data,'$.delivery_status','placed','$.delivery_updated_at',?) AS BLOB)
                    WHERE message_uid=? AND json_extract(data,'$.delivery_status') IN ('queued','registered')",params![micros(),uid])?;
            }
            Ok(ok())
        })
    }

    /// Final failure only. A transient link failure should leave the queue intact.
    pub fn set_error(&self, uid: &str, error: &str) -> Result<Value> {
        ensure!(!error.is_empty(), "empty error");
        self.write(|db| {
            let mut m = chats::find(db, uid)?;
            ensure!(
                m["author_key"] == self.profile(db)?["peer_key"]
                    && m["chat_id"] != SAVED_MESSAGES
                    && m["delivery_status"] != "placed",
                "message cannot fail"
            );
            m["send_error"] = json!(error);
            m["delivery_updated_at"] = json!(micros());
            remove(&mut m, "delivery_status");
            db.execute("DELETE FROM pending_chunks WHERE file_id=?", [uid])?;
            db.execute("DELETE FROM chunks WHERE file_id=?", [uid])?;
            chats::update(db, &m)?;
            Ok(m)
        })
    }

    /// Only authenticated envelope bytes may be supplied by the transport.
    /// A relay delivery cannot silently replace a locally queued attachment.
    pub fn store_chunk(&self, uid: &str, index: usize, data: &[u8], ttl: i64) -> Result<Value> {
        let env = Envelope::from_bytes(data)?;
        ensure!(
            env.message_id == uid && env.chunk_index == index && ttl > 0,
            "invalid chunk"
        );
        self.write(|db|{
            let n=db.execute("INSERT INTO chunks(file_id,chunk_index,data,created_at,ttl_seconds)
                SELECT ?1,?2,?3,?4,?5 WHERE NOT EXISTS(SELECT 1 FROM saved_message_files WHERE file_id=?1)
                ON CONFLICT(file_id,chunk_index) DO NOTHING", params![uid,i64::try_from(index)?,data,now(),ttl.min(FILE_TTL)])?;
            if n==0 {
                let same:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM chunks WHERE file_id=? AND chunk_index=? AND data=?)",params![uid,i64::try_from(index)?,data],|r|r.get(0))?;
                ensure!(same,"conflicting chunk");
            }
            Ok(ok())
        })
    }

    /// Local diagnostic only. Count unexpired pieces without reading ciphertext.
    pub fn stored_chunk_count(&self, file_id: &str) -> Result<usize> {
        let count: i64 = self.db()?.query_row(
            &format!(
                "SELECT count(*) FROM chunks WHERE file_id=? AND {START}+ttl_seconds>unixepoch()"
            ),
            [file_id],
            |r| r.get(0),
        )?;
        Ok(usize::try_from(count)?)
    }

    pub fn chunk(&self, uid: &str, index: usize) -> Result<Value> {
        let db = self.db()?;
        let v=db.query_row(&format!("SELECT data,min(ttl_seconds,{START}+ttl_seconds-unixepoch())
            FROM chunks WHERE file_id=?1 AND chunk_index=?2 AND {START}+ttl_seconds>unixepoch()
            AND NOT EXISTS(SELECT 1 FROM saved_message_files WHERE file_id=?1)"),params![uid,i64::try_from(index)?],|r|{
            Ok(json!({"data":STANDARD.encode(r.get_ref(0)?.as_blob()?),"ttl_seconds":r.get::<_,i64>(1)?}))}).optional()?;
        Ok(v.unwrap_or(Value::Null))
    }

    pub fn file_content(&self, uid: &str) -> Result<Vec<u8>> {
        let (author, meta, parts) = {
            let db = self.db()?;
            let (author,meta):(String,String)=db.query_row("SELECT coalesce(json_extract(m.data,'$.author_key'),m.login),f.value
                FROM attachment_refs a JOIN messages m USING(message_uid),json_each(m.data,'$.files') f
                WHERE a.file_id=?1 AND json_extract(f.value,'$.file_id')=?1 LIMIT 1",[uid],|r|Ok((r.get(0)?,r.get(1)?))).context("unknown attachment")?;
            let mut stmt=db.prepare(&format!("SELECT data FROM chunks WHERE file_id=? AND {START}+ttl_seconds>unixepoch() ORDER BY chunk_index"))?;
            let mut rows = stmt.query([uid])?;
            let mut envelopes = Vec::new();
            while let Some(row) = rows.next()? {
                envelopes.push(Envelope::from_bytes(row.get_ref(0)?.as_blob()?)?);
            }
            (author, parse(meta)?, envelopes)
        };
        let (_, signature) = author
            .split_once(':')
            .context("unknown attachment author")?;
        huginn_wire::decrypt_file(signature, &meta, &parts)
    }
}

impl Core {
    /// Only call after a fresh directory check for the same authenticated
    /// account on a different device. Never expose saved chunks on the relay path.
    pub fn replica_chunk(&self, uid: &str, index: usize) -> Result<Value> {
        let db = self.db()?;
        let sql = format!(
            "SELECT data,min(ttl_seconds,{START}+ttl_seconds-unixepoch())
            FROM chunks WHERE file_id=?1 AND chunk_index=?2 AND {START}+ttl_seconds>unixepoch()
            AND EXISTS(SELECT 1 FROM saved_message_files WHERE file_id=?1)"
        );
        let part=db.query_row(&sql,params![uid,i64::try_from(index)?],|r|{
            Ok(json!({"data":STANDARD.encode(r.get_ref(0)?.as_blob()?),"ttl_seconds":r.get::<_,i64>(1)?}))
        }).optional()?;
        Ok(part.unwrap_or(Value::Null))
    }
}
