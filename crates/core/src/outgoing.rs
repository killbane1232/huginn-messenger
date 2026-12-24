use super::*;

pub(super) fn validate_markup(markup: &Value) -> Result<()> {
    if markup.is_null() {
        return Ok(());
    }
    for buttons in markup["inline_keyboard"]
        .as_array()
        .context("missing inline_keyboard")?
    {
        let buttons = buttons.as_array().context("invalid buttons")?;
        ensure!(!buttons.is_empty(), "empty button row");
        for button in buttons {
            required(button, "text")?;
            ensure!(
                (1..=64).contains(&text(button, "callback_data").len()),
                "invalid callback data"
            );
        }
    }
    Ok(())
}

pub(super) fn validate_options(request: &Value) -> Result<()> {
    validate_markup(&request["reply_markup"])?;
    if !request["reply_parameters"].is_null() {
        required(&request["reply_parameters"], "message_id")?;
    }
    Ok(())
}

fn source_name(path: &str) -> Result<&str> {
    Path::new(path)
        .file_name()
        .and_then(|v| v.to_str())
        .context("invalid attachment filename")
}

fn editable(m: &Value, me: &Value) -> Result<()> {
    ensure!(
        m["author_key"] == me["peer_key"]
            && m["from"] == me["username"]
            && m["hidden"] != true
            && m["callback_query"].is_null()
            && m["group_invitation"].is_null(),
        "only your own messages can be edited"
    );
    Ok(())
}

fn device(me: &Value) -> &str {
    // A profile may create a private attachment before the first RNS launch.
    // The local fallback is never stored as the routable RNS endpoint.
    if text(me, "id").is_empty() {
        text(me, "peer_key")
    } else {
        text(me, "id")
    }
}

impl Core {
    pub(super) fn compose(&self, db: &Connection, chat: &str, body: &str) -> Result<Value> {
        ensure!(
            !chat.trim().is_empty() && !chat.contains('\0'),
            "invalid chat"
        );
        ensure!(
            !body.starts_with(INVITATION_PREFIX),
            "reserved group invitation"
        );
        let me = self.profile(db)?;
        let chat = if chat == text(&me, "peer_key") {
            SAVED_MESSAGES
        } else {
            chat
        };
        Ok(
            json!({"chat_id":chat,"msg_id":id(),"author_key":me["peer_key"],"from":me["login"],"text":body,"timestamp":now()}),
        )
    }

    pub fn send(&self, chat_id: &str, body: &str) -> Result<Value> {
        self.send_json(&json!({"chat_id":chat_id,"text":body}))
    }

    pub fn send_json(&self, request: &Value) -> Result<Value> {
        let files: Vec<String> = if request["files"].is_null() {
            Vec::new()
        } else {
            serde_json::from_value(request["files"].clone())?
        };
        let chat = required(request, "chat_id")?;
        let body = text(request, "text");
        ensure!(!files.is_empty() || !body.is_empty(), "empty message");
        validate_options(request)?;
        let ttl = request["ttl_seconds"].as_i64().unwrap_or_default();
        self.write(|db| {
            let mut m = self.compose(db, chat, body)?;
            for k in ["reply_parameters", "reply_markup"] {
                if !request[k].is_null() {
                    m[k] = request[k].clone();
                }
            }
            if !request["reply_to"].is_null() {
                m["reply_parameters"] = json!({"message_id":required(request,"reply_to")?});
            }
            self.enqueue(db, m, &files, ttl, false)
        })
    }

    pub fn send_callback(&self, message_id: &str, row: usize, column: usize) -> Result<Value> {
        self.enqueue_callback(message_id, row, column, None)
    }

    /// Check the revision rendered by the client in the same transaction that
    /// looks up the command. An edit may have reassigned the button's position.
    pub fn send_callback_at_revision(
        &self,
        message_id: &str,
        row: usize,
        column: usize,
        revision: i64,
        revision_id: &str,
    ) -> Result<Value> {
        self.enqueue_callback(message_id, row, column, Some((revision, revision_id)))
    }

    fn enqueue_callback(
        &self,
        message_id: &str,
        row: usize,
        column: usize,
        expected: Option<(i64, &str)>,
    ) -> Result<Value> {
        self.write(|db| {
            let source = chats::find(db, message_id)?;
            let author = required(&source, "author_key")?;
            ensure!(
                source["chat_id"] != SAVED_MESSAGES
                    && author != text(&self.profile(db)?, "peer_key")
                    && !account::lookup(db, author)?.is_null(),
                "not an incoming button"
            );
            let revision = source["revision"].as_i64().unwrap_or(0);
            let revision_id = text(&source, "revision_id");
            if let Some(expected) = expected {
                ensure!(
                    expected == (revision, revision_id),
                    "message buttons changed"
                );
            }
            let button = &source["reply_markup"]["inline_keyboard"][row][column];
            let mut m = self.compose(db, author, "")?;
            m["hidden"] = json!(true);
            m["reply_parameters"] = json!({"message_id":message_id});
            m["callback_query"] = json!({"id":m["msg_id"],"button_text":required(button,"text")?,
                "data":required(button,"callback_data")?, "message_revision":revision,
                "message_revision_id":revision_id});
            self.enqueue(db, m, &[], 0, false)
        })
    }

    // The transaction spans history and every payload. Any attachment,
    // validation or SQL failure rolls back the entire send.
    pub(super) fn enqueue(
        &self,
        db: &Connection,
        mut m: Value,
        paths: &[String],
        ttl: i64,
        retry: bool,
    ) -> Result<Value> {
        ensure!(ttl >= 0, "invalid TTL");
        let ttl = if ttl == 0 { account::ttl(db)? } else { ttl };
        let me = self.profile(db)?;
        ensure!(m["author_key"] == me["peer_key"], "wrong active profile");
        let sender = required(&me, "peer_key")?;
        let saved = m["chat_id"] == SAVED_MESSAGES;
        let peer = account::lookup(db, text(&m, "chat_id"))?;
        let missing = !saved && text(&peer, "encryption_key").is_empty();
        ensure!(!retry || !missing, "recipient not found");
        let is_group = peer["is_fake"] == true;
        if is_group {
            m["chat_id"] = peer["id"].clone();
        }
        let recipient = if saved {
            sender
        } else if missing {
            text(&m, "chat_id")
        } else {
            text(&peer, "peer_key")
        }
        .to_owned();
        if !saved {
            m["ttl_seconds"] = json!(ttl);
        }
        remove(&mut m, "files");
        let mut files = Vec::new();
        for path in paths {
            let filename = source_name(path)?;
            if missing {
                files.push(json!({"file_id":id(),"filename":filename,"file_path":path}));
                continue;
            }
            let file = std::fs::File::open(path).context("cannot read attachment")?;
            let metadata = file.metadata()?;
            ensure!(metadata.is_file(), "not a regular attachment");
            let mut meta = huginn_wire::encrypt_file_reader(
                &self.keys,
                device(&me),
                filename,
                std::io::BufReader::new(file),
                metadata.len().try_into()?,
                |envelope| {
                    self.queue_chunk(
                        db,
                        &envelope,
                        sender,
                        if saved { None } else { Some("") },
                        FILE_TTL,
                    )
                },
            )?;
            if !saved {
                meta["file_path"] = json!(path);
            }
            files.push(meta);
        }
        if !files.is_empty() {
            m["files"] = Value::Array(files);
        }
        if missing {
            m["send_error"] = json!("recipient not found");
        } else if !saved {
            remove(&mut m, "send_error");
            m["delivery_status"] = json!("queued");
            m["delivery_updated_at"] = json!(micros());
            let mut payload = m.clone();
            if !m["group_invitation"].is_null() {
                ensure!(
                    !is_group && m["group_invitation"]["status"] == "sent",
                    "invalid invitation"
                );
                let secrets = groups::private_group(db, required(&m["group_invitation"], "uid")?)?;
                payload["text"] = json!(format!("{INVITATION_PREFIX}{secrets}"));
            }
            self.queue_payload(db, &me, &peer, &payload, ttl)?;
        }
        if retry {
            ensure!(db.execute("UPDATE messages SET login=?,data=?,state_updated_at=? WHERE message_uid=? AND json_extract(data,'$.send_error')<>''",
                params![recipient,serde_json::to_vec(&m)?,micros(),text(&m,"msg_id")])?==1,"failed message no longer exists");
        } else {
            ensure!(
                chats::insert(db, &recipient, &m)?,
                "duplicate or deleted message"
            );
            self.record_bot_message(db, &m, false)?;
        }
        Ok(m)
    }

    fn queue_payload(
        &self,
        db: &Connection,
        me: &Value,
        peer: &Value,
        payload: &Value,
        ttl: i64,
    ) -> Result<()> {
        let parts = huginn_wire::encrypt_message(
            &self.keys,
            device(me),
            text(peer, "id"),
            required(peer, "encryption_key")?,
            payload,
        )?;
        for part in parts {
            self.queue_chunk(
                db,
                &part,
                required(me, "peer_key")?,
                Some(required(peer, "peer_key")?),
                ttl,
            )?;
        }
        Ok(())
    }

    pub fn retry(&self, uid: &str) -> Result<Value> {
        self.write(|db| {
            let m = chats::find(db, uid)?;
            required(&m, "send_error")?;
            let paths = m["files"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|f| Ok(required(f, "file_path")?.to_owned()))
                .collect::<Result<Vec<_>>>()?;
            let ttl = m["ttl_seconds"].as_i64().unwrap_or_default();
            self.enqueue(db, m, &paths, ttl, true)
        })
    }

    pub fn delete_failed(&self, uid: &str) -> Result<Value> {
        self.write(|db| {
            let m = chats::find(db, uid)?;
            required(&m, "send_error")?;
            ensure!(
                m["author_key"] == self.profile(db)?["peer_key"],
                "not your message"
            );
            db.execute("INSERT OR IGNORE INTO deleted_messages VALUES (?)", [uid])?;
            db.execute("DELETE FROM messages WHERE message_uid=?", [uid])?;
            Ok(ok())
        })
    }

    pub fn edit(&self, uid: &str, body: &str) -> Result<Value> {
        self.edit_json(&json!({"message_id": uid, "text": body}))
    }

    /// Check the version the editor actually displayed, not a separate read
    /// taken just before saving. Version and outbox changes share one commit.
    pub fn edit_json(&self, req: &Value) -> Result<Value> {
        let uid = required(req, "message_id")?;
        ensure!(
            req.get("text").is_some() || req.get("reply_markup").is_some(),
            "missing changes"
        );
        let body = req
            .get("text")
            .map(|v| v.as_str().context("invalid text"))
            .transpose()?;
        ensure!(
            !body.is_some_and(|s| s.starts_with(INVITATION_PREFIX)),
            "invalid message edit"
        );
        let expected = req
            .get("expected_revision")
            .filter(|v| !v.is_null())
            .map(|v| v.as_i64().context("invalid expected revision"))
            .transpose()?;
        let expected_id = text(req, "expected_revision_id");
        match expected {
            Some(n) => ensure!(
                n >= 0 && (n == 0 || !expected_id.is_empty()),
                "invalid expected message version"
            ),
            None => ensure!(
                expected_id.is_empty(),
                "expected_revision_id requires expected_revision"
            ),
        }
        validate_markup(&req["reply_markup"])?;
        self.write(|db| {
            let me = self.profile(db)?;
            let mut m = chats::find(db,uid)?;
            editable(&m,&me)?;
            let current = m["revision"].as_i64().unwrap_or(0);
            if let Some(expected)=expected {
                ensure!(expected==current && expected_id==text(&m,"revision_id"),"message was changed; reload its latest version");
            }
            if !text(req,"chat_id").is_empty() {
                ensure!(req["chat_id"]==m["chat_id"],"message belongs to another chat");
            }
            if let Some(body)=body { m["text"]=json!(body); }
            if let Some(markup)=req.get("reply_markup") {
                if markup.is_null() { remove(&mut m,"reply_markup"); }
                else { m["reply_markup"]=markup.clone(); }
            }
            ensure!(!text(&m,"text").is_empty() || m["files"].as_array().is_some_and(|files|!files.is_empty()),"empty message");
            let revision = current.checked_add(1).context("revision overflow")?;
            m["revision"]=json!(revision);
            m["revision_id"]=json!(id());
            m["edited_at"]=json!(now());
            if m["chat_id"]!=SAVED_MESSAGES && text(&m,"send_error").is_empty() {
                let peer=account::lookup(db,required(&m,"chat_id")?)?;
                let edit=json!({
                    "message_id":uid,
                    "revision":revision,
                    "revision_id":m["revision_id"],
                    "edited_at":m["edited_at"],
                    "text":m["text"],
                    "reply_markup":m["reply_markup"]
                });
                let payload=json!({"msg_id":m["revision_id"],"text":"","timestamp":m["edited_at"],"edit":edit});
                self.queue_payload(db,&me,&peer,&payload,account::ttl(db)?)?;
                db.execute("INSERT INTO message_transport_receipts VALUES (?)",[text(&m,"revision_id")])?;
            }
            chats::update(db,&m)?;
            self.record_bot_message(db, &m, true)?;
            Ok(m)
        })
    }
}
