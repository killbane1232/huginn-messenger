use anyhow::Result;
use huginn_wire::{
    compute_hash, decrypt_file, decrypt_message, encrypt_file, encrypt_file_reader,
    encrypt_message, registered_hash, verify, wire_json, Envelope, KeyFile, CHUNK_SIZE,
};
use serde_json::json;

#[test]
fn key_file_and_signature_roundtrip() -> Result<()> {
    let a = KeyFile::generate();
    let mut b = KeyFile::parse(&serde_json::to_string(&a)?)?;
    assert_eq!(a.account_key("huginn"), format!("huginn:{}", b.sign_public));
    let sig = b.sign(b"a test")?;
    verify(&a.sign_public, b"a test", &sig)?;
    assert!(verify(&a.sign_public, b"wrong", &sig).is_err());
    assert!(!format!("{a:?}").contains(&a.enc_private));
    b.enc_public = KeyFile::generate().enc_public;
    assert!(b.validate().is_err());
    b.enc_public.clone_from(&a.enc_public);
    b.sign_private = KeyFile::generate().sign_private;
    assert!(KeyFile::parse(&serde_json::to_string(&b)?).is_err());
    assert!(KeyFile::parse("{}").is_err());
    Ok(())
}

#[test]
fn wire_json_encoding_and_muninn_proofs() -> Result<()> {
    assert_eq!(
        wire_json(&json!({"k": "<&>\\\n\u{2028}\u{2029}"}))?,
        br#"{"k":"\u003c\u0026\u003e\\\n\u2028\u2029"}"#
    );
    let keys = KeyFile::generate();
    let account = keys.account_key("bird");
    let inbox = keys.inbox_recipient("device", &account)?;
    verify(
        &keys.sign_public,
        format!("huginn/inbox/v1\ndevice\n{account}").as_bytes(),
        inbox["proof"].as_str().unwrap(),
    )?;
    let receipt = keys.read_receipt(&account, "file")?;
    verify(
        &keys.sign_public,
        b"muninn/read/v1\nfile",
        receipt["signature"].as_str().unwrap(),
    )?;
    Ok(())
}

#[test]
fn message_roundtrip_and_wire_field_filtering() -> Result<()> {
    let a = KeyFile::generate();
    let b = KeyFile::generate();
    let (mut meta, _) = encrypt_file(&a, "a", "C:\\private\\test.bin", b"xyz")?;
    assert_eq!(meta["filename"], "test.bin");
    meta["file_path"] = "/private/test.bin".into();
    let message = json!({
        "msg_id": "id<&>", "text": "Я🦀".repeat(680),
        "timestamp": "2025-01-02T03:04:05.123456789Z",
        "author_key": "local", "chat_id": "hidden", "delivery_status": "queued",
        "reply_parameters": {"message_id":"reply"},
        "reply_markup": {"inline_keyboard":[[{"text":"OK","callback_data":"yes"}]]},
        "files":[meta],
    });
    let mut chunks = encrypt_message(&a, "a", "", &b.enc_public, &message)?;
    assert!(chunks.len() > 2);
    chunks.reverse();
    let env = &chunks[0];
    let encoded = env.to_bytes()?;
    assert_eq!(*env, Envelope::from_bytes(&encoded)?);
    let (hash, signature) = env.registration(&a)?;
    assert_eq!(hash, registered_hash(&encoded));
    verify(
        &a.sign_public,
        format!("muninn/expected/v1\nid<&>\n{}\n{hash}", env.chunk_index).as_bytes(),
        &signature,
    )?;
    let decoded = decrypt_message(&b, &a.sign_public, &chunks)?;
    for key in [
        "msg_id",
        "text",
        "timestamp",
        "reply_markup",
        "reply_parameters",
    ] {
        assert_eq!(decoded[key], message[key]);
    }
    for key in ["author_key", "chat_id", "delivery_status"] {
        assert!(decoded.get(key).is_none());
    }
    assert!(decoded["files"][0].get("file_path").is_none());
    Ok(())
}

#[test]
fn inconsistent_or_incomplete_chunks_are_rejected() -> Result<()> {
    let a = KeyFile::generate();
    let b = KeyFile::generate();
    let message = json!({"msg_id":"example", "text":"a".repeat(3137)});
    let original = encrypt_message(&a, "one", "two", &b.enc_public, &message)?;
    let bad = |chunks: &[Envelope]| assert!(decrypt_message(&b, &a.sign_public, chunks).is_err());
    bad(&[]);
    bad(&original[..2]);
    assert!(decrypt_message(&a, &a.sign_public, &original).is_err());
    assert!(decrypt_message(&b, &b.sign_public, &original).is_err());
    let mut copy = original.clone();
    copy[1] = original[0].clone();
    bad(&copy);
    copy[1] = encrypt_message(&a, "one", "two", &b.enc_public, &message)?[1].clone();
    bad(&copy);
    copy[1] = original[1].clone();
    copy[1].recipient_id.push('x');
    bad(&copy);
    copy[1].recipient_id.pop();
    copy[1].nonce.clear();
    bad(&copy);
    Ok(())
}

#[test]
fn attachments_include_empty_files_and_verify_metadata() -> Result<()> {
    let a = KeyFile::generate();
    for size in [0, 1, CHUNK_SIZE, CHUNK_SIZE + 1, CHUNK_SIZE * 3] {
        let data = vec![0x42; size];
        let (mut meta, mut chunks) = encrypt_file(&a, "one", "blob", &data)?;
        assert_eq!(chunks.len(), size.div_ceil(CHUNK_SIZE).max(1));
        chunks.reverse();
        assert_eq!(decrypt_file(&a.sign_public, &meta, &chunks)?, data);
        assert!(decrypt_message(&a, &a.sign_public, &chunks).is_err());
        assert!(decrypt_file(&a.sign_public, &meta, &[]).is_err());
        meta["file_hash"] = compute_hash(b"different").into();
        assert!(decrypt_file(&a.sign_public, &meta, &chunks).is_err());
    }
    for size in [0, 4] {
        assert!(encrypt_file_reader(&a, "a", "f", &b"xyz"[..], size, |_| Ok(())).is_err());
    }
    Ok(())
}

#[test]
fn edits_keep_the_transport_id_separate() -> Result<()> {
    let sender = KeyFile::generate();
    let group = KeyFile::generate();
    let edit = json!({
        "message_id":"original", "revision":1, "revision_id":"edit-id",
        "edited_at":"2025-01-02T03:04:05Z", "text":"changed", "reply_markup":null
    });
    let msg = json!({"msg_id":"edit-id","edit":edit});
    let chunks = encrypt_message(&sender, "d", "g", &group.enc_public, &msg)?;
    let received = decrypt_message(&group, &sender.sign_public, &chunks)?;
    assert_eq!(received["msg_id"], "edit-id");
    assert_eq!(received["edit"], edit);
    Ok(())
}

#[test]
fn registration_field_order_and_optional_fields() -> Result<()> {
    let keys = KeyFile::generate();
    // Independently specify the exact bytes that the directory verifies.
    let account = keys.registration(
        "device",
        "test<&>",
        "thin",
        &["rns://directory".into()],
        false,
    )?;
    let group = keys.registration("group", "group", "very_thick", &[], true)?;
    let public = format!(
        r#""encryption_key":"{}","signature_key":"{}""#,
        keys.enc_public, keys.sign_public
    );
    let requests = [
        (
            account,
            format!(
                r#"{{"muninn_servers":["rns://directory"],"id":"device","login":"test\u003c\u0026\u003e",{public},"ttl_seconds":120,"peer_flag":"thin"}}"#
            ),
        ),
        (
            group,
            format!(
                r#"{{"id":"group","login":"group",{public},"ttl_seconds":86400,"peer_flag":"very_thick","fake":true}}"#
            ),
        ),
    ];
    for (mut request, expected) in requests {
        let binding = request
            .as_object_mut()
            .unwrap()
            .remove("rns_binding")
            .unwrap();
        assert_eq!(
            request,
            serde_json::from_str::<serde_json::Value>(&expected)?
        );
        verify(
            &keys.sign_public,
            format!("huginn/rns-registration/v1\n{expected}").as_bytes(),
            binding.as_str().unwrap(),
        )?;
    }
    Ok(())
}

#[test]
fn multipart_message_attachment_and_reply() -> Result<()> {
    // The receiver sees only the serialized envelopes, in reverse order.
    fn transfer(parts: Vec<Envelope>) -> Result<Vec<Envelope>> {
        assert!(parts.len() > 1);
        parts
            .into_iter()
            .rev()
            .map(|part| Envelope::from_bytes(&part.to_bytes()?))
            .collect()
    }

    let alice = KeyFile::generate();
    let bob = KeyFile::generate();
    let data: Vec<u8> = (0..4 * CHUNK_SIZE + 1).map(|i| i as u8).collect();
    let (mut meta, file) = encrypt_file(&alice, "a", "тест.bin", &data)?;
    meta["file_path"] = "/local/тест.bin".into();
    let msg = json!({
        "msg_id":"first<&>\u{2028}", "timestamp":"2025-01-02T03:04:05.123456789Z",
        "text":"Привет! 🦀 <&>\u{2028}".repeat(90), "files":[meta],
    });
    let sent = encrypt_message(&alice, "a", "", &bob.enc_public, &msg)?;
    let received = decrypt_message(&bob, &alice.sign_public, &transfer(sent)?)?;
    assert_eq!(received["timestamp"], msg["timestamp"]);
    assert_eq!(received["text"], msg["text"]);
    let attachment = &received["files"][0];
    assert!(attachment.get("file_path").is_none());
    assert_eq!(attachment["filename"], "тест.bin");
    assert_eq!(
        decrypt_file(&alice.sign_public, attachment, &transfer(file)?)?,
        data
    );
    let response = json!({
        "msg_id":"second", "text":received["text"],
        "reply_parameters":{"message_id":received["msg_id"]},
    });
    let reply = encrypt_message(&bob, "b", "a", &alice.enc_public, &response)?;
    let decoded = decrypt_message(&alice, &bob.sign_public, &transfer(reply)?)?;
    assert_eq!(decoded["reply_parameters"]["message_id"], msg["msg_id"]);
    assert_eq!(decoded["text"], msg["text"]);
    Ok(())
}
