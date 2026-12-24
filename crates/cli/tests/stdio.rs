use anyhow::{ensure, Context, Result};
use chrono::DateTime;
use huginn_core::{Core, SAVED_MESSAGES};
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::{fs, thread};

fn lines(requests: &[Value]) -> Vec<u8> {
    let mut buffer = Vec::new();
    for req in requests {
        serde_json::to_writer(&mut buffer, req).unwrap();
        buffer.push(b'\n');
    }
    buffer
}

fn read(output: &[u8]) -> Result<Vec<Value>> {
    Ok(serde_json::Deserializer::from_slice(output)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()?)
}

fn run(profile: &Path, input: Vec<u8>, args: &[&str]) -> Result<Vec<Value>> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_huginn-cli"))
        .env_remove("MUNINN_ADDR")
        .env_remove("MUNINN_SERVERS")
        .args(["--stdio", "-username", "fixture", "--db"])
        .arg(profile)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut pipe = child.stdin.take().context("missing stdin")?;
    let writer = thread::spawn(move || pipe.write_all(&input));
    let out = child.wait_with_output()?;
    writer.join().unwrap()?;
    ensure!(out.status.success(), "CLI failed");
    read(&out.stdout)
}

#[test]
fn commands_and_reopen() -> Result<()> {
    let root = tempfile::tempdir()?;
    let profile = root.path().join("test.db");
    let file = root.path().join("файл.bin");
    fs::write(&file, vec![1u8; 2500])?;
    let first = run(
        &profile,
        lines(&[
            json!({"op":"info","id":"me"}),
            json!({"op":"peers","text":"bob"}),
            json!({"op":"send","to":SAVED_MESSAGES,"text":"Привет", "files":[file]}),
            json!({"op":"group-create","text":"Команда"}),
            json!({"op":"group-invitations"}),
            json!({"op":"group-respond","message_id":"?"}),
            json!({"op":"send","to":"unknown","files":["missing.txt"]}),
        ]),
        &["--offline", "--chunk-ttl=1d", "-peer-flag", "thick"],
    )?;
    assert_eq!(first.len(), 7);
    assert_eq!(first[0]["id"], "me");
    let info = &first[0]["result"];
    assert_eq!(info["connected"], false);
    assert_eq!(info["config"]["chunk_ttl"], "1d");
    assert_eq!(info["config"]["peer_flag"], "thick");
    assert!(info["config"].get("db_path").is_none());
    assert_eq!(first[1]["result"], json!([]));
    let send = &first[2]["result"];
    assert_eq!(send["status"], "queued");
    let uid = &send["message_id"];
    let meta = &send["message"]["files"][0];
    assert_eq!(meta["total_chunks"], 3);
    let group = &first[3]["result"];
    assert_eq!(group.as_object().unwrap().len(), 3);
    assert_eq!(first[4]["result"], json!([]));
    assert_eq!(first[5]["error"], "invalid_request");
    let second = run(
        &profile,
        lines(&[
            json!({"op":"info"}),
            json!({"op":"chunk-count","group":meta["file_id"]}),
            json!({"op":"edit","edit":{"message_id":uid,"text":"Готово","expected_revision":0}}),
            json!({"op":"history","to":SAVED_MESSAGES}),
            json!({"op":"groups"}),
            json!({"op":"group-invite","group":group["uid"],"to":"unknown"}),
            json!({"op":"history","to":"unknown"}),
            json!({"op":"edit","edit":{"message_id":uid,"text":"Stale","expected_revision":0}}),
        ]),
        &[],
    )?;
    assert_eq!(second[0]["result"], *info);
    assert_eq!(second[1]["result"], 3);
    assert_eq!(second[2]["result"]["revision"], 1);
    assert_eq!(second[3]["result"][0]["text"], "Готово");
    assert_eq!(second[4]["result"][0], *group);
    assert_eq!(second[6]["result"].as_array().unwrap().len(), 2);
    assert!(second[7]["error"].is_string());
    for failure in [&first[6], &second[5]] {
        assert_eq!(failure["result"]["status"], "failed");
        let uid = failure["result"]["message_id"].as_str().unwrap();
        assert!(failure["error"].as_str().unwrap().contains(uid));
    }
    for reply in first.iter().chain(&second) {
        let raw = reply.to_string();
        for field in [
            "enc_private",
            "sign_private",
            "__group_invite__:",
            "crypto_keys",
        ] {
            assert!(!raw.contains(field));
        }
    }
    Ok(())
}

#[test]
fn rejects_bad_lines_and_keeps_serving() -> Result<()> {
    let mut invalid = vec![b'X'; (1 << 20) + 16];
    invalid.extend_from_slice(b"\n{bad\n");
    invalid.extend(lines(&[
        json!({"op":"bad","id":"x"}),
        json!({"op":"groups","id":"y"}),
    ]));
    let replies = run(Path::new(":memory:"), invalid, &[])?;
    assert_eq!(replies.len(), 4);
    for reply in &replies[..3] {
        assert!(reply["error"].is_string() && reply["result"].is_null());
    }
    assert_eq!(replies[2]["id"], "x");
    assert_eq!(replies[3], json!({"id":"y","result":[]}));
    Ok(())
}

#[test]
fn history_across_pages() -> Result<()> {
    let mut requests = (0..506)
        .map(|i| json!({"op":"send","to":SAVED_MESSAGES,"text":i.to_string()}))
        .collect::<Vec<_>>();
    requests.push(json!({"op":"history","to":SAVED_MESSAGES}));
    let replies = run(Path::new(":memory:"), lines(&requests), &[])?;
    let history = replies.last().unwrap()["result"].as_array().unwrap();
    assert_eq!(history.len(), 506);
    for pair in history.windows(2) {
        assert!(
            (pair[0]["timestamp"].as_str(), pair[0]["msg_id"].as_str())
                < (pair[1]["timestamp"].as_str(), pair[1]["msg_id"].as_str())
        );
    }
    Ok(())
}

#[test]
fn transport_starts_and_stops_without_a_server() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("config");
    fs::write(
        &config,
        "[reticulum]\n share_instance = No\n enable_transport = No\n[interfaces]\n",
    )?;
    let replies = run(
        &dir.path().join("profile.db"),
        lines(&[json!({"op":"info"})]),
        &[
            "--muninn=rns://0123456789abcdef0123456789abcdef",
            "--rns-config",
            config.to_str().unwrap(),
        ],
    )?;
    assert_eq!(replies[0]["result"]["peer_id"].as_str().unwrap().len(), 32);
    assert_eq!(replies[0]["result"]["connected"], false);
    Ok(())
}

#[test]
fn respond_to_incoming_invitation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("receiver.db");
    let sender = Core::open(":memory:", "alice")?;
    let group = sender.create_group("Команда")?;
    let mut credentials = serde_json::to_value(sender.group_keys(group["uid"].as_str().unwrap())?)?;
    credentials["uid"] = group["uid"].clone();
    credentials["name"] = group["name"].clone();
    let receiver = Core::open(&path, "bob")?;
    receiver.receive(&json!({
        "msg_id":"invite", "timestamp":"2026-02-01T10:00:00Z",
        "author_key":sender.me()?["peer_key"],
        "text":format!("__group_invite__:{credentials}")
    }))?;
    drop(receiver);
    let replies = run(
        &path,
        lines(&[
            json!({"op":"group-invitations"}),
            json!({"op":"group-respond","message_id":"invite","accept":true}),
            json!({"op":"groups"}),
            json!({"op":"group-invitations"}),
        ]),
        &["--offline"],
    )?;
    assert_eq!(
        replies[0]["result"][0]["group_invitation"]["status"],
        "pending"
    );
    assert_eq!(
        replies[1]["result"]["group_invitation"]["status"],
        "accepted"
    );
    assert_eq!(replies[2]["result"][0]["uid"], group["uid"]);
    assert_eq!(replies[3]["result"], json!([]));
    for reply in replies {
        assert!(!reply.to_string().contains("sign_private"));
        assert!(!reply.to_string().contains("enc_private"));
    }
    Ok(())
}

#[test]
fn copied_profile_keeps_identity_and_isolates_edits() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let original = dir.path().join("original.db");
    let copy = dir.path().join("copy.db");
    let initial = run(
        &original,
        lines(&[
            json!({"op":"info"}),
            json!({"op":"send","to":SAVED_MESSAGES,"text":"План"}),
            json!({"op":"group-create","text":"Команда"}),
        ]),
        &["--offline"],
    )?;
    let first = &initial[1]["result"]["message"];
    let uid = first["msg_id"].as_str().context("missing message ID")?;
    let group = &initial[2]["result"];
    let before = fs::read(&original)?;
    fs::copy(&original, &copy)?;
    let replies = run(
        &copy,
        lines(&[
            json!({"op":"info"}),
            json!({"op":"groups"}),
            json!({"op":"edit","edit":{"message_id":uid,"text":"Новый план","expected_revision":0}}),
            json!({"op":"send","to":SAVED_MESSAGES,"text":"Ответ","reply_parameters":{"message_id":uid}}),
        ]),
        &["--offline", "--username", "different-name"],
    )?;
    assert_eq!(replies[0]["result"]["key"], initial[0]["result"]["key"]);
    assert_eq!(replies[1]["result"][0], *group);
    let edited = &replies[2]["result"];
    assert_eq!(edited["revision"], 1);
    assert_eq!(edited["text"], "Новый план");
    assert_eq!(edited["timestamp"], first["timestamp"]);
    for date in [
        &group["created_at"],
        &edited["timestamp"],
        &edited["edited_at"],
    ] {
        DateTime::parse_from_rfc3339(date.as_str().context("missing timestamp")?)?;
    }
    let history = run(
        &copy,
        lines(&[json!({"op":"history","to":SAVED_MESSAGES})]),
        &["--offline"],
    )?;
    let messages = history[0]["result"].as_array().context("missing history")?;
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0], *edited);
    assert_eq!(messages[1]["reply_parameters"]["message_id"], uid);
    assert_eq!(messages[1]["msg_id"], replies[3]["result"]["message_id"]);
    assert_eq!(fs::read(&original)?, before);
    Ok(())
}
