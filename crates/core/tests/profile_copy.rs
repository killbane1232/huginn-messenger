use anyhow::Result;
use base64::{engine::general_purpose::STANDARD, Engine};
use huginn_core::Core;
use huginn_wire::{decrypt_message, Envelope};
use serde_json::json;
use std::fs;

#[test]
fn copied_profile_keeps_queue_while_imported_snapshot_omits_it() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let original = dir.path().join("huginn.db");
    let copy = dir.path().join("copy.db");
    let core = Core::open(&original, "alice")?;
    let me = core.set_peer_id("phone")?;
    let account = me["peer_key"].as_str().unwrap();
    core.save_config(&json!({"chunk_ttl":"1d"}))?;
    core.upsert_peer(&Core::open(":memory:", "bob")?.set_peer_id("tablet")?)?;
    let team = core.create_group("team")?;
    let group = team["uid"].as_str().unwrap();
    let first = core.send(group, "Первое")?;
    let id = first["msg_id"].as_str().unwrap();
    let snapshot = core.export_snapshot()?;
    drop(core);

    fs::copy(&original, &copy)?;
    let core = Core::open(&copy, "different")?;
    assert_eq!(core.me()?["peer_key"], account);
    assert_eq!(core.config()?["chunk_ttl"], "1d");
    assert_eq!(core.peers()?[0]["login"], "bob");
    assert_eq!(core.groups()?[0]["uid"], group);
    assert_eq!(
        core.history(group, 10, None)?["messages"][0]["text"],
        "Первое"
    );
    let queue = core.outbox(10)?;
    assert_eq!(queue[0]["file_id"], id);
    let envelope = Envelope::from_bytes(&STANDARD.decode(queue[0]["data"].as_str().unwrap())?)?;
    let body = decrypt_message(
        &core.group_keys(group)?,
        &core.keys()?.sign_public,
        &[envelope],
    )?;
    assert_eq!(body["text"], "Первое");

    let mut second_device = Core::open(":memory:", "other")?;
    second_device.import_profile(account, core.keys()?, &snapshot)?;
    assert_eq!(second_device.me()?["peer_key"], account);
    assert_eq!(second_device.groups()?[0]["uid"], group);
    assert_eq!(second_device.peers()?[0]["login"], "bob");
    let imported = second_device.message(id)?;
    assert_eq!(imported["text"], "Первое");
    assert!(imported["delivery_status"].is_null());
    assert_eq!(second_device.outbox(10)?, json!([]));

    core.send(group, "Второе")?;
    assert_eq!(core.outbox(10)?.as_array().unwrap().len(), 2);
    // Outbox reads report the remaining lifetime, which can tick down
    // between the two reads. Compare every persistent field exactly.
    let mut original_queue = Core::open(&original, "alice")?.outbox(10)?;
    assert_eq!(original_queue.as_array().unwrap().len(), 1);
    let initial_ttl = queue[0]["ttl_seconds"].as_i64().unwrap();
    let remaining = original_queue[0]["ttl_seconds"].as_i64().unwrap();
    assert!((1..=initial_ttl).contains(&remaining));
    original_queue[0]["ttl_seconds"] = json!(initial_ttl);
    assert_eq!(original_queue, queue);
    Ok(())
}
