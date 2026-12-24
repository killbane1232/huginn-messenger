use super::*;

pub(super) fn version(v: &Value) -> (i64, &str) {
    (
        v["revision"].as_i64().unwrap_or_default(),
        text(v, "revision_id"),
    )
}

pub(super) fn merge_edits(db: &Connection, uid: &str) -> Result<(Value, bool)> {
    let mut m = chats::find(db, uid)?;
    if m.is_null() {
        return Ok((m, false));
    }
    let raw: Option<String> = db
        .query_row(
            "SELECT CAST(data AS TEXT) FROM pending_message_edits
        WHERE message_id=? AND author_key=? AND chat_id=?",
            [uid, text(&m, "author_key"), text(&m, "chat_id")],
            |r| r.get(0),
        )
        .optional()?;
    let mut changed = false;
    if let Some(raw) = raw {
        let edit = parse(raw)?;
        if version(&edit) > version(&m)
            && m["group_invitation"].is_null()
            && m["callback_query"].is_null()
        {
            merge_edit_fields(&mut m, &edit);
            chats::update(db, &m)?;
            changed = true;
        }
    }
    db.execute(
        "DELETE FROM pending_message_edits WHERE message_id=?",
        [uid],
    )?;
    Ok((m, changed))
}

fn receive_edit(
    db: &Connection,
    uid: &str,
    author: &str,
    chat: &str,
    edit: &Value,
) -> Result<(Value, bool)> {
    let target = required(edit, "message_id")?;
    ensure!(
        version(edit).0 > 0
            && version(edit).1 == uid
            && Uuid::parse_str(uid).is_ok()
            && !text(edit, "text").starts_with(INVITATION_PREFIX),
        "invalid edit"
    );
    timestamp(required(edit, "edited_at")?)?;
    outgoing::validate_markup(&edit["reply_markup"])?;
    let previous: Option<String> = db
        .query_row(
            "SELECT CAST(data AS TEXT) FROM pending_message_edits
        WHERE message_id=? AND author_key=? AND chat_id=?",
            [target, author, chat],
            |r| r.get(0),
        )
        .optional()?;
    if previous
        .map(parse)
        .transpose()?
        .is_none_or(|prev| version(edit) > version(&prev))
    {
        db.execute("INSERT OR REPLACE INTO pending_message_edits(message_id,author_key,chat_id,data)
            SELECT ?1,?2,?3,?4 WHERE NOT EXISTS(SELECT 1 FROM deleted_messages WHERE message_uid=?1)",
            params![target,author,chat,serde_json::to_vec(edit)?])?;
    }
    db.execute(
        "INSERT OR IGNORE INTO message_transport_receipts VALUES (?)",
        [uid],
    )?;
    merge_edits(db, target)
}

impl Core {
    pub fn has_message(&self, uid: &str) -> Result<bool> {
        Ok(self.db()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE message_uid=?1)
            OR EXISTS(SELECT 1 FROM deleted_messages WHERE message_uid=?1)
            OR EXISTS(SELECT 1 FROM message_transport_receipts WHERE transport_id=?1)",
            [uid],
            |r| r.get(0),
        )?)
    }

    /// The transport must derive author_key from the authenticated peer, and
    /// chat_id from the recipient inbox. Never accept these from the payload.
    pub fn receive(&self, request: &Value) -> Result<Value> {
        let uid = required(request, "msg_id")?;
        let author = required(request, "author_key")?;
        let (login, signature) = author.split_once(':').context("missing sender key")?;
        ensure!(
            !login.is_empty() && STANDARD.decode(signature)?.len() == 32,
            "invalid sender"
        );
        let chat = request["chat_id"].as_str().unwrap_or(author);
        ensure!(
            chat != SAVED_MESSAGES,
            "saved messages require account replication"
        );
        self.write(|db| {
            if chat!=author {
                let known:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM group_chats WHERE uid=?)",[chat],|r|r.get(0))?;
                ensure!(known,"unknown group");
            }
            if !request["edit"].is_null() {
                let (message, changed) = receive_edit(db,uid,author,chat,&request["edit"])?;
                if changed {
                    self.record_bot_message(db, &message, true)?;
                }
                return Ok(message);
            }
            let mut m=json!({"msg_id":uid,"chat_id":chat,"from":login,"author_key":author,"text":text(request,"text"),
                "timestamp":required(request,"timestamp")?});
            let mut invitation=None;
            if let Some(raw)=text(request,"text").strip_prefix(INVITATION_PREFIX) {
                let valid=chat==author && request["callback_query"].is_null() && request["reply_markup"].is_null()
                    && request["reply_parameters"].is_null() && request["files"].as_array().is_none_or(Vec::is_empty);
                if valid { invitation=groups::parse_invite(raw).ok(); }
                let receipt=match &invitation {
                    Some(group)=>groups::receipt(group,"pending"),
                    None=>groups::receipt(&Value::Null,"invalid")
                };
                m["text"]=receipt["name"].clone();
                m["group_invitation"]=receipt;
            } else {
                outgoing::validate_options(request)?;
                for key in ["files","reply_markup","reply_parameters","revision","revision_id","edited_at","callback_query"] {
                    if !request[key].is_null() {m[key]=request[key].clone();}
                }
                if let Some(files)=m.get_mut("files") {
                    for file in files.as_array_mut().context("invalid files")? {
                        required(file,"file_id")?;
                        remove(file,"file_path");
                    }
                }
                if !m["callback_query"].is_null() {
                    ensure!(m["callback_query"]["id"]==uid && !m["reply_parameters"].is_null(),"invalid callback");
                    m["hidden"]=json!(true);
                }
            }
            if !chats::insert(db,author,&m)? {return chats::find(db,uid);}
            if m["files"].is_array() { downloads::track(db,uid)?; }
            if let Some(group)=invitation {
                db.execute("INSERT INTO pending_group_invitations VALUES (?,?,?)",params![uid,author,serde_json::to_vec(&group)?])?;
            }
            if m["hidden"]!=true && m["author_key"]!=self.profile(db)?["peer_key"] {
                db.execute("INSERT INTO notification_inbox VALUES (?)",[uid])?;
            }
            let (message, _) = merge_edits(db,uid)?;
            self.record_bot_message(db, &message, false)?;
            Ok(message)
        })
    }
}

pub(super) fn merge_edit_fields(m: &mut Value, edit: &Value) {
    for field in [
        "text",
        "reply_markup",
        "revision",
        "revision_id",
        "edited_at",
    ] {
        if edit[field].is_null() {
            remove(m, field);
        } else {
            m[field] = edit[field].clone();
        }
    }
}
