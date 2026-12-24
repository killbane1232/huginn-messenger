use super::*;

const VISIBLE: &str =
    "coalesce(json_extract(data,'$.hidden'),0)=0 AND json_extract(data,'$.callback_query') IS NULL";

pub(super) fn find(db: &Connection, uid: &str) -> Result<Value> {
    let value: Option<String> = db
        .query_row(
            "SELECT CAST(data AS TEXT) FROM messages WHERE message_uid=?",
            [uid],
            |r| r.get(0),
        )
        .optional()?;
    Ok(value.map(parse).transpose()?.unwrap_or(Value::Null))
}

pub(super) fn insert(db: &Connection, login: &str, msg: &Value) -> Result<bool> {
    let n=db.execute("INSERT INTO messages(message_uid,login,sender_login,chat_id,data,created_at,state_updated_at)
        VALUES(?,?,?,?,?,?,?) ON CONFLICT(message_uid) DO NOTHING",params![required(msg,"msg_id")?, login, required(msg,"from")?, required(msg,"chat_id")?, serde_json::to_vec(msg)?, timestamp(required(msg,"timestamp")?)?, micros()])?;
    Ok(n == 1)
}

pub(super) fn update(db: &Connection, msg: &Value) -> Result<()> {
    let n = db.execute(
        "UPDATE messages SET data=?,state_updated_at=? WHERE message_uid=?",
        params![serde_json::to_vec(msg)?, micros(), required(msg, "msg_id")?],
    )?;
    ensure!(n == 1, "message not found");
    Ok(())
}

impl Core {
    pub fn message(&self, uid: &str) -> Result<Value> {
        find(&*self.db()?, uid)
    }

    /// The cursor uses unpadded base64url. A message ID
    /// breaks ties for messages sharing the same Unix microsecond.
    pub fn history(&self, chat_id: &str, limit: usize, before: Option<&Value>) -> Result<Value> {
        ensure!(
            !chat_id.is_empty() && (1..=500).contains(&limit),
            "invalid page"
        );
        let (at, uid) = match before.and_then(Value::as_str) {
            None | Some("") => {
                ensure!(
                    before.is_none_or(|v| v.is_null() || v.is_string()),
                    "invalid cursor"
                );
                (i64::MAX, String::new())
            }
            Some(encoded) => {
                let cursor: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded)?)?;
                ensure!(cursor["chat"] == chat_id, "wrong chat for cursor");
                (
                    cursor["at"].as_i64().context("missing cursor timestamp")?,
                    required(&cursor, "id")?.to_owned(),
                )
            }
        };
        let db = self.db()?;
        let mut stmt=db.prepare(&format!("SELECT CAST(data AS TEXT),CAST(created_at AS INTEGER),message_uid FROM messages
            WHERE chat_id=? AND {VISIBLE} AND (created_at,message_uid)<(?,?) ORDER BY created_at DESC,message_uid DESC LIMIT ?"))?;
        let mut rows = stmt.query(params![chat_id, at, uid, i64::try_from(limit + 1)?])?;
        let mut messages = Vec::new();
        let mut last = Value::Null;
        let mut next = Value::Null;
        while let Some(row) = rows.next()? {
            if messages.len() == limit {
                next = Value::String(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&last)?));
                break;
            }
            let msg = parse(row.get(0)?)?;
            required(&msg, "msg_id")?;
            messages.push(msg);
            last = json!({"at":row.get::<_,i64>(1)?,"id":row.get::<_,String>(2)?,"chat":chat_id});
        }
        Ok(json!({"messages":messages,"has_more":!next.is_null(),"next_cursor":next}))
    }

    pub fn chats(&self) -> Result<Value> {
        let db = self.db()?;
        let me = self.profile(&db)?;
        // Walk distinct chat IDs using the cursor index. A list refresh must
        // not decode JSON for every historical message. The correlated query
        // below only decodes rows up to each chat's newest visible message.
        let sql=format!("WITH RECURSIVE known(chat_id) AS (
              SELECT min(chat_id) FROM messages
              UNION ALL
              SELECT (SELECT min(chat_id) FROM messages WHERE chat_id>known.chat_id)
                FROM known WHERE chat_id IS NOT NULL
            ), ids(chat_id) AS (
              SELECT ?1 UNION SELECT uid FROM group_chats
              UNION SELECT peer_id FROM stored_peers WHERE is_fake=0 AND peer_id<>?2
              UNION SELECT chat_id FROM known WHERE chat_id IS NOT NULL
            ), unread AS (
              SELECT chat_id,count(*) AS n FROM notification_inbox JOIN messages USING(message_uid) GROUP BY chat_id
            )
            SELECT json_object('chat_id',c.chat_id,
              'kind', CASE WHEN c.chat_id=?1 THEN 'saved' WHEN g.uid IS NOT NULL THEN 'group' ELSE 'peer' END,
              'name', CASE WHEN c.chat_id=?1 THEN 'Избранное' ELSE coalesce(g.name,nullif(n.name,''),p.login,substr(c.chat_id,1,instr(c.chat_id||':',':')-1)) END,
              'online',json(CASE WHEN r.seen+r.ttl>unixepoch() THEN 'true' ELSE 'false' END),
              'last_message',json(CAST(m.data AS TEXT)),'unread',coalesce(u.n,0))
            FROM ids c
            LEFT JOIN group_chats g ON g.uid=c.chat_id
            LEFT JOIN stored_peers p ON p.peer_id=c.chat_id AND p.is_fake=0
            LEFT JOIN peer_names n ON n.peer_key=c.chat_id
            LEFT JOIN routes r ON r.peer_key=c.chat_id
            LEFT JOIN unread u ON u.chat_id=c.chat_id
            LEFT JOIN messages m ON m.rowid=(SELECT rowid FROM messages WHERE chat_id=c.chat_id AND {VISIBLE}
                ORDER BY created_at DESC,message_uid DESC LIMIT 1)
            WHERE c.chat_id=?1 OR ((m.rowid IS NOT NULL OR p.peer_id IS NOT NULL OR g.uid IS NOT NULL)
                AND c.chat_id NOT IN (SELECT chat_id FROM hidden_chats))
            ORDER BY m.created_at DESC,m.message_uid DESC,c.chat_id");
        collect_values(&db, &sql, [SAVED_MESSAGES, text(&me, "peer_key")])
    }

    /// One cursor-index seek per requested chat, in a consistent snapshot.
    pub fn chat_previews(&self, ids: &[String]) -> Result<Value> {
        let sql = format!(
            "SELECT c.value, CAST(m.data AS TEXT)
            FROM json_each(?) c JOIN messages m ON m.rowid=(
              SELECT rowid FROM messages WHERE chat_id=c.value AND {VISIBLE}
              ORDER BY created_at DESC,message_uid DESC LIMIT 1
            )"
        );
        let db = self.db()?;
        let mut stmt = db.prepare_cached(&sql)?;
        let mut rows = stmt.query([serde_json::to_string(ids)?])?;
        let mut previews = json!({});
        while let Some(row) = rows.next()? {
            let chat: String = row.get(0)?;
            previews[chat] = parse(row.get(1)?)?;
        }
        Ok(previews)
    }

    pub fn delete_chat(&self, chat_id: &str) -> Result<Value> {
        ensure!(!chat_id.trim().is_empty(), "invalid chat");
        self.write(|db| {
            db.execute("INSERT OR IGNORE INTO deleted_messages SELECT message_uid FROM messages WHERE chat_id=?", [chat_id])?;
            db.execute("UPDATE file_downloads SET stopped_at=unixepoch(),cancelled_at=unixepoch()
                WHERE completed_at IS NULL AND file_id IN (
                 SELECT file_id FROM attachment_refs JOIN messages USING(message_uid)
                 GROUP BY file_id HAVING max(chat_id<>? OR original_path<>'')=0)",[chat_id])?;
            db.execute("DELETE FROM messages WHERE chat_id=?", [chat_id])?;
            db.execute("INSERT OR IGNORE INTO hidden_chats(chat_id) VALUES (?)",[chat_id])?;
            Ok(ok())
        })
    }

    pub fn notifications(&self) -> Result<Value> {
        collect_values(&*self.db()?, "SELECT CAST(m.data AS TEXT) FROM notification_inbox JOIN messages m USING(message_uid) ORDER BY m.rowid LIMIT 500",[])
    }

    pub fn ack_notification(&self, id: &str) -> Result<Value> {
        self.db()?
            .execute("DELETE FROM notification_inbox WHERE message_uid=?", [id])?;
        Ok(ok())
    }

    pub fn unread_count(&self, chat_id: &str) -> Result<i64> {
        Ok(self.db()?.query_row(
            "SELECT count(*) FROM notification_inbox JOIN messages USING(message_uid) WHERE chat_id=?",
            [chat_id], |r|r.get(0))?)
    }

    pub fn ack_chat(&self, chat_id: &str) -> Result<Value> {
        self.db()?.execute("DELETE FROM notification_inbox WHERE message_uid IN (SELECT message_uid FROM messages WHERE chat_id=?)",[chat_id])?;
        Ok(ok())
    }

    pub fn ack_notifications(&self, ids: &[String]) -> Result<Value> {
        self.db()?.execute(
            "DELETE FROM notification_inbox WHERE message_uid IN (SELECT value FROM json_each(?))",
            [serde_json::to_string(ids)?],
        )?;
        Ok(ok())
    }
}
