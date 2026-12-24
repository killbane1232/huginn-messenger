use super::*;

impl Core {
    /// Opt in before starting the transport. Events commit with live message
    /// mutations. Opening a profile and importing history never replay commands.
    pub fn enable_bot_updates(&mut self) {
        self.bot_updates = true;
    }

    pub(super) fn record_bot_message(
        &self,
        db: &Connection,
        message: &Value,
        edited: bool,
    ) -> Result<()> {
        if !self.bot_updates {
            return Ok(());
        }
        let mut data = message.clone();
        if data["hidden"] == true {
            // Callbacks stay out of chat history and notifications. Only their
            // recipient sees the incoming callback through the bot feed.
            if !data["callback_query"].is_object()
                || data["author_key"] == self.profile(db)?["peer_key"]
            {
                return Ok(());
            }
            remove(&mut data, "hidden");
        }
        let kind = if edited { "message_edited" } else { "message" };
        db.execute(
            "INSERT INTO bot_updates(owner,kind,data) VALUES(?,?,?)",
            params![self.keys.sign_public, kind, serde_json::to_vec(&data)?],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_live_distinct_messages_and_revisions_are_queued() -> Result<()> {
        let mut core = Core::open(":memory:", "bot")?;
        let mut message = json!({"msg_id":id(),"author_key":format!("alice:{}",STANDARD.encode([1;32])),
            "text":"first", "timestamp":now()});
        core.receive(&message)?;
        core.enable_bot_updates();
        core.receive(&message)?;
        message["msg_id"] = json!(id());
        let revision = id();
        let mut edit = json!({"msg_id":revision,"author_key":message["author_key"],
            "edit":{"message_id":message["msg_id"],"revision":1,"revision_id":revision,"text":"early","edited_at":now()}});
        core.receive(&edit)?;
        core.receive(&message)?;
        core.receive(&message)?;
        core.receive(&edit)?;
        let revision = id();
        edit["msg_id"] = json!(revision);
        edit["edit"]["revision_id"] = json!(revision);
        edit["edit"]["revision"] = json!(2);
        edit["edit"]["text"] = json!("latest");
        core.receive(&edit)?;
        core.receive(&edit)?;
        message["reply_parameters"] = json!({"message_id":message["msg_id"]});
        message["msg_id"] = json!(id());
        message["callback_query"] = json!({"id":message["msg_id"],"data":"ok"});
        assert_eq!(core.receive(&message)?["hidden"], true);
        let db = core.db()?;
        let mut query = db
            .prepare("SELECT kind,CAST(data AS TEXT) FROM bot_updates WHERE owner=? ORDER BY id")?;
        let rows = query
            .query_map([&core.keys.sign_public], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].0, "message");
        assert_eq!(parse(rows[0].1.clone())?["text"], "early");
        assert_eq!(rows[1].0, "message_edited");
        assert_eq!(parse(rows[1].1.clone())?["text"], "latest");
        let callback = parse(rows[2].1.clone())?;
        assert!(callback["hidden"].is_null());
        assert_eq!(callback["callback_query"]["data"], "ok");
        Ok(())
    }

    #[test]
    fn event_failure_rolls_back_message() -> Result<()> {
        let mut core = Core::open(":memory:", "bot")?;
        core.enable_bot_updates();
        core.db()?.execute_batch("CREATE TRIGGER reject_update BEFORE INSERT ON bot_updates BEGIN SELECT RAISE(ABORT,'full'); END;")?;
        let uid = id();
        assert!(core
            .receive(
                &json!({"msg_id":uid,"author_key":format!("alice:{}",STANDARD.encode([1;32])),
            "text":"command", "timestamp":now()})
            )
            .is_err());
        assert!(!core.has_message(&uid)?);
        Ok(())
    }
}
