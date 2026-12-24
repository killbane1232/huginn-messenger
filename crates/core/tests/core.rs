use anyhow::Result;
use base64::{engine::general_purpose::STANDARD, Engine};
use huginn_core::{Core, SAVED_MESSAGES};
use huginn_wire::{decrypt_message, Envelope};
use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::tempdir;

fn pair() -> Result<(Core, Core, String, String)> {
    let a = Core::open(":memory:", "alice")?;
    let b = Core::open(":memory:", "bob")?;
    let pa = a.set_peer_id("11111111111111111111111111111111")?;
    let pb = b.set_peer_id("22222222222222222222222222222222")?;
    a.upsert_peer(&pb)?;
    b.upsert_peer(&pa)?;
    Ok((
        a,
        b,
        pa["peer_key"].as_str().unwrap().into(),
        pb["peer_key"].as_str().unwrap().into(),
    ))
}

fn payload(a: &Core, b: &Core, uid: &str, group: Option<&str>) -> Result<Value> {
    let parts = a.outbox(200)?;
    let mut envelopes = Vec::new();
    for row in parts
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["file_id"] == uid)
    {
        let data = STANDARD.decode(row["data"].as_str().unwrap())?;
        let e = Envelope::from_bytes(&data)?;
        let (hash, sig) = e.registration(&a.keys()?)?;
        assert_eq!(row["hash"], hash);
        assert_eq!(row["signature"], sig);
        envelopes.push(e);
    }
    let keys = if let Some(g) = group {
        b.group_keys(g)?
    } else {
        b.keys()?
    };
    let mut m = decrypt_message(&keys, &a.keys()?.sign_public, &envelopes)?;
    m["author_key"] = a.me()?["peer_key"].clone();
    m["chat_id"] = group.map_or_else(|| m["author_key"].clone(), |uid| json!(uid));
    Ok(m)
}

#[test]
fn profiles_open_existing_and_rollback_invalid_settings() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("data/huginn.db");
    let core = Core::open(&path, "алиса")?;
    let original = core.me()?;
    assert!(!original.to_string().contains("private"));
    core.save_config(&json!({"chunk_ttl":"1d","muninn":"rns://00112233445566778899001122334455"}))?;
    assert!(core
        .save_config(&json!({"chunk_ttl":"1m","peer_flag":"bogus"}))
        .is_err());
    let saved = core.send(SAVED_MESSAGES, "Первое")?;
    assert!(core.save_config(&json!({"username":"someone"})).is_err());
    assert_eq!(core.chats()?[0]["last_message"], saved);
    assert_eq!(core.outbox(5)?, json!([]));
    drop(core);
    let reopened = Core::open(&path, "ignore")?;
    assert_eq!(reopened.me()?, original);
    assert_eq!(reopened.config()?["chunk_ttl"], "1d");
    assert_eq!(
        reopened.history(SAVED_MESSAGES, 30, None)?["messages"],
        json!([saved])
    );
    drop(reopened);
    let db = Connection::open(&path)?;
    assert_eq!(
        db.query_row("SELECT count(*) FROM schema_version", [], |r| r
            .get::<_, i64>(0))?,
        28
    );
    db.execute(
        "UPDATE config_values SET value='invalid' WHERE name='crypto_keys'",
        [],
    )?;
    assert!(Core::open(&path, "reset").is_err());
    assert_eq!(
        db.query_row(
            "SELECT value FROM config_values WHERE name='crypto_keys'",
            [],
            |r| r.get::<_, String>(0)
        )?,
        "invalid"
    );
    Ok(())
}

#[test]
fn history_cursor_replay_and_notifications_are_atomic() -> Result<()> {
    let (_, b, ak, _) = pair()?;
    for id in ["a", "b", "c"] {
        let msg = json!({"msg_id":id,"author_key":ak,"text":id,"timestamp":"2026-03-11T09:10:11.456789Z",
            "send_error":"injected","from":"not alice","hidden":true});
        b.receive(&msg)?;
        b.receive(&msg)?;
    }
    b.rename_peer(&ak, "Кот")?;
    let chats = b.chats()?;
    assert_eq!(chats[0]["name"], "Кот");
    assert_eq!(b.search_peers("КОТ")?[0]["peer_key"], ak);
    assert_eq!(
        b.chat_previews(&[ak.clone(), "unknown".into()])?[&ak]["msg_id"],
        "c"
    );
    assert_eq!(chats[0]["unread"], 3);
    let first = b.history(&ak, 2, None)?;
    assert_eq!(first["messages"][0]["msg_id"], "c");
    assert_eq!(first["messages"][1]["from"], "alice");
    assert!(first["messages"][0]["send_error"].is_null());
    let second = b.history(&ak, 2, first.get("next_cursor"))?;
    assert_eq!(second["messages"][0]["msg_id"], "a");
    assert!(!second["has_more"].as_bool().unwrap());
    assert!(b.history("wrong", 2, first.get("next_cursor")).is_err());
    b.ack_notifications(&["c".into(), "b".into()])?;
    assert_eq!(b.notifications()?.as_array().unwrap().len(), 1);
    b.delete_chat(&ak)?;
    b.receive(&first["messages"][0])?;
    assert_eq!(b.chats()?.as_array().unwrap().len(), 1);
    assert!(b.has_message("c")?);
    assert_eq!(b.notifications()?, json!([]));
    b.receive(
        &json!({"msg_id":"d","author_key":ak,"text":"new","timestamp":"2026-03-12T09:10:11Z"}),
    )?;
    assert_eq!(b.chats()?[0]["unread"], 1);
    Ok(())
}

#[test]
fn queued_chunks_ack_and_early_edit() -> Result<()> {
    let (a, b, ak, bk) = pair()?;
    let msg = a.send(&bk, &"д".repeat(1500))?;
    let uid = msg["msg_id"].as_str().unwrap();
    let edit = a.edit(uid, "исправлено")?;
    let rev = edit["revision_id"].as_str().unwrap();
    let initial = payload(&a, &b, uid, None)?;
    let patch = payload(&a, &b, rev, None)?;
    assert!(b.receive(&patch)?.is_null());
    assert!(b.has_message(rev)?);
    assert!(b.message(uid)?.is_null());
    assert_eq!(b.receive(&initial)?["text"], "исправлено");
    assert!(b.edit(uid, " чужой текст").is_err());
    assert_eq!(b.history(&ak, 1, None)?["messages"][0]["revision"], 1);
    let first = a.outbox(1)?;
    assert_eq!(a.outbox_page(1, 1)?[0]["chunk_index"], 1);
    assert!(a.mark_placed_checked(uid, 0, "stale").is_err());
    a.mark_registered_checked(uid, 0, first[0]["hash"].as_str().unwrap())?;
    for p in a
        .outbox(50)?
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| p["file_id"] == uid)
    {
        assert_eq!(a.message(uid)?["delivery_status"], "registered");
        a.mark_placed_checked(
            uid,
            p["chunk_index"].as_u64().unwrap() as usize,
            p["hash"].as_str().unwrap(),
        )?;
    }
    assert_eq!(a.message(uid)?["delivery_status"], "placed");
    Ok(())
}

#[test]
fn group_consent_no_secret_leaks_and_group_delivery() -> Result<()> {
    let (a, b, ak, bk) = pair()?;
    let group = a.create_group("Тест")?;
    let gid = group["uid"].as_str().unwrap();
    for denied in ["", SAVED_MESSAGES, gid, &ak] {
        assert!(a.invite(gid, denied).is_err());
    }
    let failed = a.invite(gid, "unknown")?;
    assert!(failed["send_error"].is_string());
    assert_eq!(a.message(failed["msg_id"].as_str().unwrap())?, failed);
    assert!(a.outbox(5)?.as_array().unwrap().is_empty());
    let invitation = a.invite(gid, &bk)?;
    let uid = invitation["msg_id"].as_str().unwrap();
    let wire = payload(&a, &b, uid, None)?;
    assert!(wire["text"]
        .as_str()
        .unwrap()
        .starts_with("__group_invite__:"));
    let visible = b.receive(&wire)?;
    assert_eq!(visible["group_invitation"]["status"], "pending");
    assert_eq!(b.groups()?, json!([]));
    for v in [
        a.chats()?,
        a.groups()?,
        b.chats()?,
        b.notifications()?,
        b.invitations()?,
    ] {
        assert!(!v.to_string().contains("private"));
    }
    b.respond_invitation(uid, true)?;
    b.respond_invitation(uid, true)?;
    assert!(b.respond_invitation(uid, false).is_err());
    assert_eq!(b.invitations()?, json!([]));
    assert_eq!(b.notifications()?, json!([]));
    assert_eq!(b.groups()?[0]["sign_public"], group["sign_public"]);
    let group_msg = a.send(gid, "Привет")?;
    let received = b.receive(&payload(
        &a,
        &b,
        group_msg["msg_id"].as_str().unwrap(),
        Some(gid),
    )?)?;
    assert_eq!(received["chat_id"], gid);
    let second = a.invite(gid, &bk)?;
    let uid = second["msg_id"].as_str().unwrap();
    b.receive(&payload(&a, &b, uid, None)?)?;
    b.respond_invitation(uid, false)?;
    assert_eq!(b.message(uid)?["group_invitation"]["status"], "declined");
    Ok(())
}

#[test]
fn manual_downloads_gate_legacy_and_new_attachments_until_requested() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("document.bin");
    let db = dir.path().join("profile.db");
    std::fs::write(&path, [42u8; 1550])?;
    let alice = Core::open(":memory:", "alice")?;
    let bob = Core::open(&db, "bob")?;
    let target = bob.set_peer_id("phone")?;
    alice.upsert_peer(&target)?;
    let send = |bob: &Core| -> Result<String> {
        let msg = alice.send_json(&json!({"chat_id":target["peer_key"],"files":[path]}))?;
        let incoming = payload(&alice, bob, msg["msg_id"].as_str().unwrap(), None)?;
        bob.receive(&incoming)?;
        Ok(msg["files"][0]["file_id"].as_str().unwrap().into())
    };
    let old = send(&bob)?;
    assert!(bob.download_allowed(&old)?);
    bob.retry_download(&old)?; // A legacy attempt is not permission in manual mode.
    let chunk = |index| -> Result<Vec<u8>> {
        Ok(STANDARD.decode(alice.chunk(&old, index)?["data"].as_str().unwrap())?)
    };
    bob.store_chunk(&old, 0, &chunk(0)?, 3600)?;
    drop(bob);

    let open = || Core::open(&db, "").map(Core::with_manual_downloads);
    let bob = open()?;
    let new = send(&bob)?;
    for _ in 0..2 {
        let records = bob.file_downloads()?;
        assert_eq!(records.as_array().unwrap().len(), 2);
        assert!(records
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["status"] == "available"));
        assert!(!bob.download_allowed(&old)?);
        assert!(!bob.download_allowed(&new)?);
    }
    assert_eq!(bob.stored_chunk_count(&old)?, 1);
    bob.retry_download(&old)?;
    assert!(bob.download_allowed(&old)?);
    assert!(!bob.download_allowed(&new)?);
    drop(bob);

    let bob = open()?;
    assert!(bob.download_allowed(&old)?);
    bob.cancel_download(&old)?;
    drop(bob);
    let bob = open()?;
    assert!(!bob.download_allowed(&old)?);
    bob.retry_download(&old)?;
    bob.store_chunk(&old, 1, &chunk(1)?, 3600)?;
    assert_eq!(bob.file_content(&old)?, vec![42u8; 1550]);
    drop(bob);
    let bob = open()?;
    let records = bob.file_downloads()?;
    assert!(records
        .as_array()
        .unwrap()
        .iter()
        .any(|r| r["file_id"] == old && r["status"] == "ready"));
    assert!(!bob.download_allowed(&new)?);
    bob.clear_personal_chunks(std::slice::from_ref(&old))?;
    assert!(!bob.download_allowed(&old)?);
    assert_eq!(bob.stored_chunk_count(&old)?, 0);
    // A cleaned-up outgoing original has no remote retry action.
    let alice = alice.with_manual_downloads();
    alice.clear_personal_chunks(std::slice::from_ref(&new))?;
    assert_eq!(alice.file_downloads()?[0]["status"], "unavailable");
    assert!(alice.retry_download(&new).is_err());
    Ok(())
}

#[test]
fn attachments_stream_and_do_not_leak_local_paths() -> Result<()> {
    let (a, b, _, bk) = pair()?;
    let dir = tempdir()?;
    let path = dir.path().join("данные.txt");
    let data = vec![42u8; 2300];
    std::fs::write(&path, &data)?;
    let missing = dir.path().join("missing.txt");
    assert!(a
        .send_json(&json!({"chat_id":bk,"files":[path,missing]}))
        .is_err());
    assert_eq!(a.outbox(5)?, json!([]));
    let msg = a.send_json(&json!({"chat_id":bk,"files":[path],"reply_to":"original"}))?;
    let uid = msg["msg_id"].as_str().unwrap();
    let file = msg["files"][0]["file_id"].as_str().unwrap();
    let urgent = a.send(&bk, "hello")?;
    assert_eq!(a.outbox(2)?[0]["file_id"], uid);
    assert_eq!(a.outbox(2)?[1]["file_id"], urgent["msg_id"]);
    assert_eq!(a.outbox_page(1, 2)?[0]["file_id"], file);
    let body = payload(&a, &b, uid, None)?;
    assert_eq!(body["reply_parameters"]["message_id"], "original");
    assert!(body["files"][0]["file_path"].is_null());
    b.receive(&body)?;
    assert_eq!(b.file_downloads()?[0]["author_key"], a.me()?["peer_key"]);
    assert_eq!(b.file_downloads()?[0]["status"], "downloading");
    assert!(!b.has_file(file, 3)?);
    assert!(b.download_allowed(file)?);
    b.cancel_download(file)?;
    assert_eq!(b.file_downloads()?[0]["status"], "cancelled");
    assert!(!b.download_allowed(file)?);
    b.retry_download(file)?;
    assert!(b.download_allowed(file)?);
    assert_eq!(b.stored_chunk_count(file)?, 0);
    for index in 0..3 {
        let chunk = a.chunk(file, index)?;
        let data = STANDARD.decode(chunk["data"].as_str().unwrap())?;
        b.store_chunk(file, index, &data, 3600)?;
        assert_eq!(b.stored_chunk_count(file)?, index + 1);
    }
    assert!(b.has_file(file, 3)?);
    assert_eq!(b.file_downloads()?[0]["status"], "ready");
    assert_eq!(b.file_content(file)?, data);
    b.delete_chat(body["chat_id"].as_str().unwrap())?;
    assert!(!b.download_allowed(file)?);
    assert!(b.retry_download(file).is_err());
    let private = a.send_json(&json!({"chat_id":SAVED_MESSAGES,"files":[path]}))?;
    let private_id = private["files"][0]["file_id"].as_str().unwrap();
    std::fs::remove_file(path)?;
    assert_eq!(a.file_content(private_id)?, data);
    assert!(a.chunk(private_id, 0)?.is_null());
    assert!(!a.outbox(100)?.to_string().contains(private_id));
    Ok(())
}

#[test]
fn retry_unknown_contact_and_callback_visibility() -> Result<()> {
    let a = Core::open(":memory:", "alice")?;
    let b = Core::open(":memory:", "bob")?;
    let key = b.me()?["peer_key"].as_str().unwrap().to_owned();
    let failed=a.send_json(&json!({"chat_id":key,"text":"Выбор","reply_markup":{"inline_keyboard":[[{"text":"Да","callback_data":"yes"}]]}}))?;
    let uid = failed["msg_id"].as_str().unwrap();
    assert_eq!(failed["send_error"], "recipient not found");
    assert!(a.retry(uid).is_err());
    a.upsert_peer(&b.me()?)?;
    b.upsert_peer(&a.me()?)?;
    assert_eq!(a.retry(uid)?["msg_id"], uid);
    b.receive(&payload(&a, &b, uid, None)?)?;
    let callback = b.send_callback(uid, 0, 0)?;
    let data = payload(&b, &a, callback["msg_id"].as_str().unwrap(), None)?;
    assert_eq!(data["callback_query"]["data"], "yes");
    a.receive(&data)?;
    assert_eq!(
        a.history(&key, 10, None)?["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(a.notifications()?, json!([]));
    Ok(())
}

#[test]
fn callback_rejects_replaced_button_before_enqueue() -> Result<()> {
    let (a, b, _, bk) = pair()?;
    let markup = |label: &str| json!({"inline_keyboard":[[{"text":label,"callback_data":label}]]});
    let msg = a.send_json(&json!({"chat_id":bk,"text":"Выбор","reply_markup":markup("old")}))?;
    let uid = msg["msg_id"].as_str().unwrap();
    b.receive(&payload(&a, &b, uid, None)?)?;
    let edit = a.edit_json(&json!({"message_id":uid,"reply_markup":markup("new")}))?;
    let revision_id = edit["revision_id"].as_str().unwrap();
    b.receive(&payload(&a, &b, revision_id, None)?)?;
    assert!(b.send_callback_at_revision(uid, 0, 0, 0, "").is_err());
    assert!(b.send_callback_at_revision(uid, 0, 0, 1, "other").is_err());
    assert!(b
        .send_callback_at_revision(uid, 0, 0, 2, revision_id)
        .is_err());
    assert_eq!(b.outbox(10)?, json!([]));
    let sent = b.send_callback_at_revision(uid, 0, 0, 1, revision_id)?;
    let body = payload(&b, &a, sent["msg_id"].as_str().unwrap(), None)?;
    assert_eq!(body["callback_query"]["data"], "new");
    assert_eq!(body["callback_query"]["message_revision_id"], revision_id);
    Ok(())
}

#[test]
fn edit_conflicts_reject_stale_writes_and_wrong_authors() -> Result<()> {
    let (a, b, _, bk) = pair()?;
    let msg = a.send(&bk, "before")?;
    let uid = msg["msg_id"].as_str().unwrap();
    b.receive(&payload(&a, &b, uid, None)?)?;
    let command = json!({"message_id":uid,"chat_id":bk,"text":"after","expected_revision":0});
    let edit = a.edit_json(&command)?;
    assert!(a.edit_json(&command).is_err());
    assert_eq!(a.message(uid)?, edit);
    assert_eq!(a.outbox(10)?.as_array().unwrap().len(), 2);
    let first = payload(&a, &b, edit["revision_id"].as_str().unwrap(), None)?;
    let mut fake = first.clone();
    fake["author_key"] = json!(bk);
    fake["chat_id"] = json!(bk);
    fake["msg_id"] = json!(uuid::Uuid::new_v4().to_string());
    fake["edit"]["revision_id"] = fake["msg_id"].clone();
    fake["edit"]["revision"] = json!(500);
    b.receive(&fake)?;
    assert_eq!(b.message(uid)?["text"], "before");
    let edit2=a.edit_json(&json!({"message_id":uid,"text":"third","expected_revision":1,"expected_revision_id":edit["revision_id"]}))?;
    let second = payload(&a, &b, edit2["revision_id"].as_str().unwrap(), None)?;
    b.receive(&second)?;
    b.receive(&first)?;
    assert_eq!(b.message(uid)?["text"], "third");
    assert_eq!(b.message(uid)?["revision"], 2);
    assert_eq!(b.notifications()?.as_array().unwrap().len(), 1);
    Ok(())
}

#[test]
fn restart_expiry_and_stale_ack() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("alice.db");
    let a = Core::open(&path, "a")?;
    let b = Core::open(":memory:", "b")?;
    let peer = b.me()?;
    a.upsert_peer(&peer)?;
    let msg =
        a.send_json(&json!({"chat_id":peer["peer_key"],"text":"hello","ttl_seconds":86400}))?;
    let id = msg["msg_id"].as_str().unwrap();
    let hash = a.outbox(1)?[0]["hash"].as_str().unwrap().to_string();
    drop(a);
    let db = Connection::open(&path)?;
    db.execute_batch(
        "UPDATE pending_chunks SET created_at='2001-01-01 01:02:03.123456 +0000 UTC';
                      UPDATE chunks SET created_at='2001-01-01T01:02:03Z';",
    )?;
    drop(db);
    let a = Core::open(&path, "a")?;
    assert_eq!(a.outbox(2)?, json!([]));
    assert_eq!(a.message(id)?["delivery_status"], "expired_unconfirmed");
    let retried = a.retry(id)?;
    assert_eq!(retried["ttl_seconds"], 86400);
    assert_eq!(retried["msg_id"], id);
    assert!(a.mark_placed_checked(id, 0, &hash).is_err());
    assert_eq!(a.outbox(2)?.as_array().unwrap().len(), 1);
    Ok(())
}

#[test]
fn legacy_dates_preserve_offset_and_ignore_monotonic_clock() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("time.db");
    let core = Core::open(&path, "alice")?;
    let group = core.create_group("group")?;
    let uid = group["uid"].as_str().unwrap();
    core.send(uid, "test")?;
    drop(core);
    let db = Connection::open(&path)?;
    let legacy = "2026-12-24 08:38:26.148272 +0300 MSK m=+0.012196042";
    db.execute("UPDATE group_chats SET created_at=?", [legacy])?;
    // Despite the local time being three hours ahead, this lease has expired.
    db.execute(
        "UPDATE pending_chunks SET created_at=strftime('%Y-%m-%d %H:%M:%f','now','+2 hours') || ' +0300 MSK m=+0.3', ttl_seconds=600", [],
    )?;
    drop(db);
    let core = Core::open(&path, "alice")?;
    assert_eq!(
        core.groups()?[0]["created_at"],
        "2026-12-24T08:38:26.148272+03:00"
    );
    assert_eq!(core.outbox(1)?, json!([]));
    assert_eq!(
        core.history(uid, 1, None)?["messages"][0]["delivery_status"],
        "expired_unconfirmed"
    );
    Ok(())
}
