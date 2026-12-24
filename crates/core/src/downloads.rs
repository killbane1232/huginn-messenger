use super::queue::START;
use super::*;

// The retry window for a download is independent from attachment retention.
const DOWNLOAD_WINDOW: i64 = 7 * 86400;

pub(super) fn track(db: &Connection, uid: &str) -> Result<()> {
    db.execute(
        "INSERT INTO file_downloads(file_id, filename, total_chunks, first_seen_at, expires_at)
         SELECT file_id,filename,total_chunks,unixepoch(),unixepoch()+?2
         FROM attachment_refs WHERE message_uid=?1 AND total_chunks>0
         ON CONFLICT(file_id) DO NOTHING",
        params![uid, DOWNLOAD_WINDOW],
    )?;
    Ok(())
}

impl Core {
    /// Opt in before starting the transport. Receiving or synchronizing a
    /// message only indexes its attachments until a local user requests one.
    pub fn with_manual_downloads(mut self) -> Self {
        self.manual_downloads = true;
        self
    }

    // config_values stays on this device across restarts and profile changes.
    // Scope requests to the current identity and the exact retry window.
    // Legacy attempt counters can include automatic retries, not user intent.
    pub(super) fn download_scope(&self) -> Option<String> {
        self.manual_downloads
            .then(|| format!("download-request/{}/", self.keys.sign_public))
    }

    /// Completeness only. Decryption authenticates the contents before export.
    pub fn has_file(&self, uid: &str, total: usize) -> Result<bool> {
        ensure!(total > 0, "invalid attachment length");
        Ok(self.db()?.prepare_cached(&format!(
            "SELECT count(*)=?2 FROM chunks
             WHERE file_id=?1 AND chunk_index BETWEEN 0 AND ?2-1 AND {START}+ttl_seconds>unixepoch()"
        ))?.query_row(params![uid,i64::try_from(total)?], |r|r.get(0))?)
    }

    /// Check the persisted cancellation state even after a process restart.
    /// Saved files are never requested from public storage.
    pub fn download_allowed(&self, uid: &str) -> Result<bool> {
        Ok(self
            .db()?
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM attachment_refs WHERE file_id=?1)
             AND NOT EXISTS(SELECT 1 FROM saved_message_files WHERE file_id=?1)
             AND (?2 IS NULL OR EXISTS(SELECT 1 FROM file_downloads d
                 JOIN config_values c ON c.name=?2||d.file_id AND c.value=d.expires_at
                 WHERE d.file_id=?1))
             AND NOT EXISTS(SELECT 1 FROM file_downloads WHERE file_id=?1
                 AND (cancelled_at IS NOT NULL OR stopped_at IS NOT NULL
                      OR expires_at<=unixepoch() OR completed_at IS NOT NULL))",
            )?
            .query_row(params![uid, self.download_scope()], |r| r.get(0))?)
    }

    pub fn file_downloads(&self) -> Result<Value> {
        let sql=format!("WITH downloads AS MATERIALIZED (
                SELECT d.*,
                (SELECT coalesce(nullif(json_extract(m.data,'$.author_key'),''),m.login)
                 FROM attachment_refs a JOIN messages m USING(message_uid)
                 WHERE a.file_id=d.file_id ORDER BY m.rowid LIMIT 1) AS author,
                (SELECT count(*) FROM chunks WHERE file_id=d.file_id AND chunk_index BETWEEN 0 AND d.total_chunks-1
                  AND {START}+ttl_seconds>unixepoch()) AS received
                FROM file_downloads d WHERE EXISTS(SELECT 1 FROM attachment_refs WHERE file_id=d.file_id)
            )
            SELECT json_object('file_id',file_id, 'filename',filename, 'author_key',author, 'total_chunks',total_chunks,
                'received_chunks',received, 'status', CASE
                    WHEN completed_at IS NOT NULL AND (?1 IS NULL OR received=total_chunks) THEN 'completed'
                    WHEN ?1 IS NOT NULL AND received<total_chunks AND NOT EXISTS(SELECT 1
                        FROM attachment_refs WHERE file_id=downloads.file_id AND original_path='') THEN 'unavailable'
                    WHEN cancelled_at IS NOT NULL THEN 'cancelled'
                    WHEN received=total_chunks AND total_chunks>0 THEN 'ready'
                    WHEN stopped_at IS NOT NULL THEN 'stopped'
                    WHEN ?1 IS NOT NULL AND NOT EXISTS(SELECT 1 FROM config_values
                        WHERE name=?1||downloads.file_id AND value=downloads.expires_at) THEN 'available'
                    WHEN expires_at<=unixepoch() THEN 'expired'
                    ELSE 'downloading' END)
            FROM downloads ORDER BY first_seen_at DESC,file_id");
        collect_values(&*self.db()?, &sql, [self.download_scope()])
    }

    pub fn cancel_download(&self, uid: &str) -> Result<Value> {
        let n = self.db()?.execute(
            "UPDATE file_downloads SET cancelled_at=unixepoch(),stopped_at=unixepoch()
             WHERE file_id=? AND completed_at IS NULL AND cancelled_at IS NULL
             AND EXISTS (SELECT 1 FROM attachment_refs WHERE file_id=file_downloads.file_id)",
            [uid],
        )?;
        ensure!(n == 1, "download not active");
        Ok(ok())
    }

    pub fn retry_download(&self, uid: &str) -> Result<Value> {
        self.write(|db| {
            let n = db.execute(
                "UPDATE file_downloads SET stopped_at=NULL, cancelled_at=NULL, completed_at=NULL,
                 first_seen_at=unixepoch(),expires_at=unixepoch()+?2
                 WHERE file_id=?1 AND (completed_at IS NULL OR ?3) AND
                   EXISTS (SELECT 1 FROM attachment_refs WHERE file_id=?1 AND original_path='')",
                params![uid, DOWNLOAD_WINDOW, self.manual_downloads],
            )?;
            ensure!(n == 1, "attachment unavailable for retry");
            if let Some(scope) = self.download_scope() {
                // Preserve expired entries in the download manager, and leave
                // other profiles' requests alone when pruning deleted messages.
                db.execute(
                    "DELETE FROM config_values WHERE name GLOB 'download-request/*'
                     AND substr(name,1,length(?1))=?1 AND NOT EXISTS(SELECT 1
                         FROM attachment_refs WHERE file_id=substr(config_values.name,length(?1)+1))",
                    [&scope],
                )?;
                db.execute(
                    "INSERT OR REPLACE INTO config_values(name,value)
                     SELECT ?1||file_id,expires_at FROM file_downloads WHERE file_id=?2",
                    params![scope, uid],
                )?;
            }
            db.execute(
                "INSERT INTO download_details(file_id,attempts) VALUES (?,1)
                 ON CONFLICT(file_id) DO UPDATE SET attempts=attempts+1,failure=''",
                [uid],
            )?;
            Ok(ok())
        })
    }
}

impl Core {
    /// Only referenced attachments can be selected. A message payload and
    /// chunks stored only for other peers are never part of personal storage.
    pub fn personal_chunks(&self) -> Result<Value> {
        collect_values(
            &*self.db()?,
            "WITH files AS (
                 SELECT file_id, max(filename) AS name FROM attachment_refs a
                 WHERE NOT EXISTS (SELECT 1 FROM messages m WHERE m.message_uid=a.file_id)
                 GROUP BY file_id
             ), pieces AS (
                 SELECT c.file_id,c.chunk_index,length(c.data) bytes
                 FROM files f JOIN chunks c USING(file_id)
                 UNION ALL
                 SELECT p.file_id,p.chunk_index,length(p.data)
                 FROM files f JOIN pending_chunks p USING(file_id) WHERE p.persist=1
             )
             SELECT json_object('file_id',file_id,'filename',name,'chunk_count',count(DISTINCT chunk_index),
                   'chunk_bytes',sum(bytes))
             FROM files JOIN pieces USING(file_id) GROUP BY file_id ORDER BY name,file_id",
            [],
        )
    }

    /// Explicit local cleanup. Do not follow attachment paths or remove the
    /// message, its original file or any previously exported copy.
    pub fn clear_personal_chunks(&self, ids: &[String]) -> Result<()> {
        ensure!(!ids.is_empty(), "Выберите хотя бы один файл");
        self.write(|db| {
            for id in ids {
                let allowed: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM attachment_refs WHERE file_id=?1)
                     AND NOT EXISTS(SELECT 1 FROM messages WHERE message_uid=?1)
                     AND NOT EXISTS(SELECT 1 FROM pending_chunks WHERE file_id=?1 AND persist=0)",
                    [id], |r|r.get(0)
                )?;
                ensure!(allowed, "Вложение недоступно для очистки");
                db.execute(
                    "INSERT INTO file_downloads(file_id,filename,total_chunks,first_seen_at,expires_at,stopped_at,cancelled_at)
                     SELECT file_id,filename,total_chunks,unixepoch(),unixepoch(),unixepoch(),unixepoch()
                     FROM attachment_refs WHERE file_id=? LIMIT 1
                     ON CONFLICT(file_id) DO UPDATE SET stopped_at=unixepoch(),cancelled_at=unixepoch()",
                    [id],
                )?;
                for table in ["chunks", "pending_chunks", "failed_chunks"] {
                    db.execute(&format!("DELETE FROM {table} WHERE file_id=?"), [id])?;
                }
            }
            Ok(())
        })
    }

    pub fn attachment_uses_path(&self, path: &str) -> Result<bool> {
        Ok(self.db()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM attachment_refs WHERE original_path=?1)
             OR EXISTS(SELECT 1 FROM file_downloads WHERE local_path=?1)",
            [path],
            |r| r.get(0),
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn local_storage_cleanup_is_scoped_and_atomic() -> Result<()> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("test.txt");
        std::fs::write(&source, b"private")?;
        let core = Core::open(":memory:", "alice")?;
        let sent =
            core.send_json(&json!({"chat_id":SAVED_MESSAGES,"text":"note","files":[source]}))?;
        let msg = sent["msg_id"].as_str().unwrap();
        let file = sent["files"][0]["file_id"].as_str().unwrap();
        let rows = core.personal_chunks()?;
        assert_eq!(rows[0]["file_id"], file);
        assert_eq!(rows[0]["chunk_count"], 1);
        assert!(rows[0]["chunk_bytes"].as_u64().unwrap() > 0);
        assert!(core
            .clear_personal_chunks(&[file.into(), msg.into()])
            .is_err());
        assert_eq!(core.file_content(file)?, b"private");
        core.clear_personal_chunks(&[file.into()])?;
        assert_eq!(core.personal_chunks()?, json!([]));
        assert_eq!(core.message(msg)?["text"], "note");
        assert_eq!(std::fs::read(source)?, b"private");
        assert!(core.pending_saved_files()?.as_array().unwrap().is_empty());
        Ok(())
    }
}
