use anyhow::Result;
use base64::{engine::general_purpose::STANDARD, Engine};
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use huginn_core::{Core, SAVED_MESSAGES};
use serde_json::{json, Value};

#[test]
fn full_profile_import_switches_rows_and_retains_device_identity() -> Result<()> {
    let source = Core::open(":memory:", "alice")?;
    let alice = source.set_peer_id("phone")?;
    let account = alice["peer_key"].as_str().unwrap();
    let mut target = Core::open(":memory:", "bob")?;
    let bob = target.set_peer_id("tablet")?;
    let bob_keys = target.keys()?;
    target.send(SAVED_MESSAGES, "bob's local history")?;
    source.upsert_peer(&bob)?;
    source.rename_peer(bob["peer_key"].as_str().unwrap(), "Bob")?;
    source.create_group("A")?;
    source.send(SAVED_MESSAGES, "a private note")?;
    source.send("missing", "failed local send")?;
    let snapshot = source.export_snapshot()?;
    let wire: Value = serde_json::from_reader(GzDecoder::new(&snapshot[..]))?;
    assert_eq!(wire["messages"].as_array().unwrap().len(), 1);
    assert!(wire["groups"][0]["sign_private"].is_string());
    assert!(wire["messages"][0]["data"].is_string());
    assert!(target
        .import_profile(account, target.keys()?, &snapshot)
        .is_err());
    let mut malformed = wire;
    malformed["messages"][0]["message_uid"] = json!("tampered");
    let mut encoded = GzEncoder::new(Vec::new(), Compression::fast());
    serde_json::to_writer(&mut encoded, &malformed)?;
    assert!(target
        .import_profile(account, source.keys()?, &encoded.finish()?)
        .is_err());
    assert_eq!(target.me()?, bob);
    assert_eq!(target.groups()?, json!([]));
    target.import_profile(account, source.keys()?, &snapshot)?;
    assert_eq!(target.me()?["peer_key"], account);
    assert_eq!(target.me()?["peer_id"], "tablet");
    assert_eq!(target.notifications()?, json!([]));
    assert_eq!(target.outbox(10)?, json!([]));
    assert_eq!(target.peers()?[0]["custom_name"], "Bob");
    assert_eq!(target.groups()?[0]["uid"], source.groups()?[0]["uid"]);
    assert_eq!(
        target.history(SAVED_MESSAGES, 10, None)?["messages"][0]["text"],
        "a private note"
    );
    target.import_profile(bob["peer_key"].as_str().unwrap(), bob_keys, &[])?;
    assert_eq!(target.me()?, bob);
    assert_eq!(target.groups()?, json!([]));
    assert_eq!(
        target.history(SAVED_MESSAGES, 10, None)?["messages"][0]["text"],
        "bob's local history"
    );
    Ok(())
}

#[test]
fn incremental_edits_acknowledgements_and_tombstones() -> Result<()> {
    let a = Core::open(":memory:", "alice")?;
    let me = a.set_peer_id("phone")?;
    let account = me["peer_key"].as_str().unwrap();
    let mut b = Core::open(":memory:", "blank")?;
    b.set_peer_id("tablet")?;
    b.import_profile(account, a.keys()?, &[])?;
    let original = a.send(SAVED_MESSAGES, "old note")?;
    let uid = original["msg_id"].as_str().unwrap();
    let (checkpoint, data) = a.export_state("tablet", account)?;
    assert!(b.import_state("phone", "wrong", checkpoint, &data).is_err());
    assert!(b
        .import_state("phone", account, checkpoint + 1, &data)
        .is_err());
    assert_eq!(b.import_state("phone", account, checkpoint, &data)?, 1);
    assert_eq!(b.import_state("phone", account, checkpoint, &data)?, 0);
    a.acknowledge_state("tablet", checkpoint)?;
    a.acknowledge_state("tablet", checkpoint - 1)?;
    a.edit(uid, "new note")?;
    let (next, data) = a.export_state("tablet", account)?;
    assert_eq!(b.import_state("phone", account, next, &data)?, 1);
    assert_eq!(b.message(uid)?["text"], "new note");
    b.delete_chat(SAVED_MESSAGES)?;
    assert_eq!(b.import_state("phone", account, next, &data)?, 0);
    assert!(b.message(uid)?.is_null());
    assert_eq!(b.notifications()?, json!([]));
    Ok(())
}

#[test]
fn manual_saved_files_require_a_local_request_after_sync_and_profile_switch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("saved.bin");
    std::fs::write(&path, b"private attachment")?;
    let phone = Core::open(":memory:", "alice")?;
    let me = phone.set_peer_id("phone")?;
    let account = me["peer_key"].as_str().unwrap();
    let mut tablet = Core::open(":memory:", "bob")?.with_manual_downloads();
    let other = tablet.set_peer_id("tablet")?;
    let keys = tablet.keys()?;
    tablet.import_profile(account, phone.keys()?, &phone.export_snapshot()?)?;
    let saved = phone.send_json(&json!({"chat_id":SAVED_MESSAGES,"files":[path]}))?;
    let uid = saved["files"][0]["file_id"].as_str().unwrap();
    let (checkpoint, snapshot) = phone.export_state("tablet", account)?;
    tablet.import_state("phone", account, checkpoint, &snapshot)?;
    assert_eq!(tablet.file_downloads()?[0]["status"], "available");
    assert_eq!(tablet.pending_saved_files()?, json!([]));
    assert_eq!(tablet.next_saved_chunk(uid, 0)?, None);
    let bytes = STANDARD.decode(phone.replica_chunk(uid, 0)?["data"].as_str().unwrap())?;
    assert!(tablet.store_replica_chunk(uid, 0, &bytes, 3600).is_err());
    tablet.retry_download(uid)?;
    assert_eq!(tablet.next_saved_chunk(uid, 0)?, Some(0));
    tablet.import_profile(other["peer_key"].as_str().unwrap(), keys, &[])?;
    assert_eq!(tablet.pending_saved_files()?, json!([]));
    tablet.import_profile(account, phone.keys()?, &[])?;
    assert_eq!(tablet.pending_saved_files()?[0]["file_id"], uid);
    assert!(!tablet.download_allowed(uid)?);
    tablet.cancel_download(uid)?;
    assert_eq!(tablet.next_saved_chunk(uid, 0)?, None);
    tablet.retry_download(uid)?;
    tablet.store_replica_chunk(uid, 0, &bytes, 3600)?;
    assert_eq!(tablet.pending_saved_files()?, json!([]));
    assert_eq!(tablet.file_downloads()?[0]["status"], "ready");
    assert_eq!(tablet.file_content(uid)?, b"private attachment");
    Ok(())
}

#[test]
fn saved_attachments_stay_on_the_private_route() -> Result<()> {
    let a = Core::open(":memory:", "alice")?;
    let me = a.set_peer_id("phone")?;
    let account = me["peer_key"].as_str().unwrap();
    let mut b = Core::open(":memory:", "blank")?;
    b.set_peer_id("tablet")?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("blob.bin");
    let content = vec![5; 1550];
    std::fs::write(&path, &content)?;
    let saved = a.send_json(&json!({"chat_id":SAVED_MESSAGES,"files":[path]}))?;
    let uid = saved["files"][0]["file_id"].as_str().unwrap();
    b.import_profile(account, a.keys()?, &a.export_snapshot()?)?;
    assert_eq!(b.pending_saved_files()?[0]["file_id"], uid);
    assert!(!b.download_allowed(uid)?);
    b.cancel_download(uid)?;
    assert_eq!(b.next_saved_chunk(uid, 0)?, None);
    b.retry_download(uid)?;
    assert!(!b.download_allowed(uid)?);
    for index in 0..2 {
        assert_eq!(b.next_saved_chunk(uid, 0)?, Some(index));
        assert!(a.chunk(uid, index)?.is_null());
        let data = STANDARD.decode(a.replica_chunk(uid, index)?["data"].as_str().unwrap())?;
        assert!(b.store_chunk(uid, index, &data, 600).is_err());
        b.store_replica_chunk(uid, index, &data, 600)?;
        assert!(b.chunk(uid, index)?.is_null());
    }
    assert_eq!(b.pending_saved_files()?, json!([]));
    assert_eq!(b.next_saved_chunk(uid, 0)?, None);
    assert_eq!(b.file_content(uid)?, content);
    Ok(())
}
