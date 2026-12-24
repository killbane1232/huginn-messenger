use super::*;

fn valid_name(name: &str) -> bool {
    !name.trim().is_empty()
        && !name.chars().any(char::is_control)
        && !name.starts_with(INVITATION_PREFIX)
}

pub(super) fn parse_invite(raw: &str) -> Result<Value> {
    let group: Value = serde_json::from_str(raw)?;
    let uid = required(&group, "uid")?;
    let parsed = Uuid::parse_str(uid)?;
    ensure!(
        !parsed.is_nil() && uid == parsed.to_string() && valid_name(text(&group, "name")),
        "invalid group"
    );
    let keys = KeyFile::parse(raw)?;
    keys.validate()?;
    let mut group_data = serde_json::to_value(keys)?;
    group_data["uid"] = json!(uid);
    group_data["name"] = group["name"].clone();
    group_data["created_at"] = json!(now());
    Ok(group_data)
}

// Only this credential-bearing structure may enter an encrypted invitation.
// UI, history and notifications receive public fields or the receipt below.
pub(super) fn private_group(db: &Connection, uid: &str) -> Result<Value> {
    let raw: String = db
        .query_row(
            "SELECT json_object('uid',uid,'name',name,'sign_private',sign_private,
        'sign_public',sign_public,'enc_private',enc_private,'enc_public',enc_public)
        FROM group_chats WHERE uid=?",
            [uid],
            |r| r.get(0),
        )
        .context("unknown group")?;
    parse_invite(&raw)
}

pub(super) fn merge(db: &Connection, g: &Value) -> Result<bool> {
    let n=db.execute("INSERT INTO group_chats(uid,name,enc_private,enc_public,sign_private,sign_public,created_at,state_updated_at)
        VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(uid) DO NOTHING",
        params![text(g,"uid"),text(g,"name"),text(g,"enc_private"),text(g,"enc_public"),text(g,"sign_private"),text(g,"sign_public"),text(g,"created_at"),micros()])?;
    if n == 0 {
        let old = private_group(db, text(g, "uid"))?;
        ensure!(
            old["enc_public"] == g["enc_public"] && old["sign_public"] == g["sign_public"],
            "invitation conflict"
        );
    }
    Ok(n == 1)
}

pub(super) fn receipt(g: &Value, status: &str) -> Value {
    json!({"uid":text(g,"uid"),"name":text(g,"name"),"status":status})
}

pub(super) fn redact_legacy(db: &Connection) -> Result<()> {
    for table in [
        "messages",
        "inactive_messages",
        "bot_updates",
        "pending_message_edits",
        "inactive_pending_message_edits",
    ] {
        let mut last: i64 = 0;
        loop {
            let query=format!("SELECT rowid,CAST(data AS TEXT) FROM {table} WHERE rowid>? AND instr(data,?)>0 ORDER BY rowid LIMIT 128");
            let mut statement = db.prepare(&query)?;
            let batch = statement
                .query_map(params![last, INVITATION_PREFIX], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if batch.is_empty() {
                break;
            }
            for (rowid, raw) in batch {
                last = rowid;
                let mut m = parse(raw)?;
                let Some(secret) = text(&m, "text").strip_prefix(INVITATION_PREFIX) else {
                    continue;
                };
                let inv = match parse_invite(secret) {
                    Ok(group) => receipt(&group, "sent"),
                    Err(_) => receipt(&Value::Null, "invalid"),
                };
                m["text"] = inv["name"].clone();
                m["group_invitation"] = inv;
                db.execute(
                    &format!("UPDATE {table} SET data=? WHERE rowid=?"),
                    params![serde_json::to_vec(&m)?, rowid],
                )?;
            }
        }
    }
    Ok(())
}

impl Core {
    pub fn create_group(&self, name: &str) -> Result<Value> {
        ensure!(valid_name(name), "invalid group name");
        let mut g = serde_json::to_value(KeyFile::generate())?;
        g["uid"] = json!(id());
        g["name"] = json!(name);
        g["created_at"] = json!(now());
        self.write(|db| {
            let exists: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM group_chats WHERE name=?)",
                [name],
                |r| r.get(0),
            )?;
            ensure!(!exists, "group already exists");
            merge(db, &g)?;
            remove(&mut g, "sign_private");
            remove(&mut g, "enc_private");
            Ok(g)
        })
    }

    pub fn groups(&self) -> Result<Value> {
        collect_values(
            &*self.db()?,
            "SELECT json_object('uid',uid,'name',name,'sign_public',sign_public,
            'enc_public',enc_public,'created_at',profile_timestamp(created_at)) FROM group_chats ORDER BY julianday(profile_timestamp(created_at)),uid",
            [],
        )
    }

    pub fn group_keys(&self, uid: &str) -> Result<KeyFile> {
        KeyFile::parse(&private_group(&*self.db()?, uid)?.to_string())
    }

    pub fn invite(&self, uid: &str, member: &str) -> Result<Value> {
        self.write(|db| {
            let g = private_group(db, uid)?;
            let mut msg = self.compose(db, member, text(&g, "name"))?;
            ensure!(msg["chat_id"] != SAVED_MESSAGES, "invalid member");
            msg["group_invitation"] = receipt(&g, "sent");
            self.enqueue(db, msg, &[], 604800, false)
        })
    }

    pub fn invitations(&self) -> Result<Value> {
        collect_values(&*self.db()?,"SELECT CAST(m.data AS TEXT) FROM pending_group_invitations p JOIN messages m USING(message_uid)
            WHERE m.login=p.author_key AND m.chat_id=p.author_key ORDER BY m.created_at DESC,m.message_uid DESC",[])
    }

    pub fn respond_invitation(&self, uid: &str, accept: bool) -> Result<Value> {
        self.write(|db| {
            let mut m = chats::find(db, uid)?;
            let inv = &m["group_invitation"];
            ensure!(
                !inv.is_null() && required(&m, "author_key")? == required(&m, "chat_id")?,
                "invalid invitation"
            );
            let status = if accept { "accepted" } else { "declined" };
            if inv["status"] == status {
                return Ok(m);
            }
            ensure!(inv["status"] == "pending", "invitation conflict");
            let raw: String = db.query_row(
                "SELECT CAST(group_data AS TEXT) FROM pending_group_invitations
                WHERE message_uid=? AND author_key=?",
                [uid, text(&m, "author_key")],
                |r| r.get(0),
            )?;
            if accept {
                let g = parse_invite(&raw)?;
                ensure!(
                    g["uid"] == inv["uid"] && g["name"] == inv["name"],
                    "invalid group identity"
                );
                merge(db, &g)?;
            }
            m["group_invitation"]["status"] = json!(status);
            m["revision"] = json!(1);
            m["revision_id"] = json!(id());
            chats::update(db, &m)?;
            self.record_bot_message(db, &m, true)?;
            db.execute(
                "DELETE FROM pending_group_invitations WHERE message_uid=?",
                [uid],
            )?;
            db.execute("DELETE FROM notification_inbox WHERE message_uid=?", [uid])?;
            Ok(m)
        })
    }
}
