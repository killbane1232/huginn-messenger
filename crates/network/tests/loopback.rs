//! Set MUNINN_TEST_BINARY to an external Muninn executable for this end-to-end test.
//! cargo test -p huginn-network --test loopback -- --ignored --nocapture
//! A separate relay process stays online when a sender exits.
use anyhow::{Context, Result};
use huginn_core::Core;
use huginn_network::Network;
use serde_json::json;
use std::{env, fs, path::Path, process::Command, sync::Arc, thread, time::Duration};

#[path = "../../../tests/muninn.rs"]
mod muninn;
use muninn::{config, wait, Running};

fn client(dir: &Path, name: &str, port: u16, server: &str) -> Result<(Arc<Core>, Network)> {
    start_client(dir, name, port, server, false)
}

fn start_client(
    dir: &Path,
    name: &str,
    port: u16,
    server: &str,
    manual: bool,
) -> Result<(Arc<Core>, Network)> {
    let cfg = config(dir, port, false)?;
    let core = Core::open(dir.join("db"), name)?;
    let core = Arc::new(if manual {
        core.with_manual_downloads()
    } else {
        core
    });
    if name == "relay" {
        core.save_config(&json!({"peer_flag":"thick"}))?;
    }
    let network = Network::start(core.clone(), cfg, server)?;
    wait(name, || network.status()["connected"] == true)
        .with_context(|| format!("{} {:?}", name, network.status()))?;
    assert!(network.status()["last_poll_age_ms"].is_u64());
    Ok((core, network))
}

fn keyboard() -> serde_json::Value {
    json!({"inline_keyboard":[[{"text":"OK","callback_data":"ok"}]]})
}

// Publish each identifier only once its contents are visible to the other process.
fn publish(dir: &Path, name: &str, data: &str) -> Result<()> {
    let temp = tempfile::NamedTempFile::new_in(dir)?;
    fs::write(temp.path(), data)?;
    temp.persist_noclobber(dir.join(name))?;
    Ok(())
}

#[test]
#[ignore = "requires MUNINN_TEST_BINARY and loopback TCP"]
fn loopback() -> Result<()> {
    exchange_files(false)
}

#[test]
#[ignore = "requires MUNINN_TEST_BINARY and loopback TCP"]
fn manual_attachment_downloads() -> Result<()> {
    exchange_files(true)
}

fn request_attachment(core: &Core, net: &Network, file: &str) -> Result<()> {
    // Let the background workers run with a live source before the click.
    net.wake();
    thread::sleep(Duration::from_secs(2));
    assert_eq!(core.stored_chunk_count(file)?, 0);
    assert!(core
        .file_downloads()?
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["file_id"] == file && row["status"] == "available"));
    core.retry_download(file)?;
    net.wake_download(file);
    Ok(())
}

fn exchange_files(manual: bool) -> Result<()> {
    if let Ok(root) = env::var("HUGINN_TEST_RELAY") {
        let path = Path::new(&root).join("relay");
        let (relay, network) = client(
            &path,
            "relay",
            env::var("PORT")?.parse()?,
            &env::var("MUNINN")?,
        )?;
        publish(&path, "key", relay.me()?["peer_key"].as_str().unwrap())?;
        // First exercise ordinary text. The keyboard then forces a structured
        // message on the encrypted queue even when a direct link is available.
        for (request, expected, response) in [
            ("message", "hello", "reply"),
            ("button", "approve", "button-reply"),
        ] {
            let incoming = path.join(request);
            let start = std::time::Instant::now();
            while !incoming.exists() {
                anyhow::ensure!(
                    start.elapsed() < Duration::from_secs(420),
                    "Missing {request}"
                );
                thread::sleep(Duration::from_millis(100));
            }
            let id = fs::read_to_string(incoming)?;
            wait(expected, || relay.has_message(&id).unwrap())?;
            let msg = relay.message(&id)?;
            assert_eq!(msg["text"], expected);
            if request == "button" {
                assert_eq!(msg["reply_markup"], keyboard());
            }
            let reply = relay
                .send_json(&json!({"chat_id":msg["author_key"],"text":response,"reply_to":id}))?;
            network.wake();
            publish(&path, response, reply["msg_id"].as_str().unwrap())?;
        }
        wait("pairing request", || path.join("offer").exists())?;
        publish(&path, "pair", &network.pairing_code()?)?;
        wait("account received", || path.join("received").exists())?;
        let saved = path.join("private.dat");
        fs::write(&saved, [17; 1537])?;
        let update = relay.send_json(&json!({
            "chat_id":huginn_core::SAVED_MESSAGES, "text":"sync after pairing", "files":[saved]
        }))?;
        let file = update["files"][0]["file_id"].as_str().unwrap();
        assert!(relay.chunk(file, 0)?.is_null());
        publish(&path, "post-pair", update["msg_id"].as_str().unwrap())?;
        thread::sleep(Duration::from_secs(180));
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (_server, port, address) = muninn::server(root)?;
    let target = address.as_str();
    let _relay = Running(
        Command::new(env::current_exe()?)
            .args(["--ignored", "--exact", "loopback", "--nocapture"])
            .env("HUGINN_TEST_RELAY", root)
            .env("PORT", port.to_string())
            .env("MUNINN", target)
            .spawn()?,
    );
    let relay_key = root.join("relay/key");
    let (a, net) = client(&root.join("alice"), "alice", port, target)?;
    wait("relay", || relay_key.exists())?;
    let key = fs::read_to_string(relay_key)?;
    net.search(&key)?;
    assert_eq!(a.peer(&key)?["peer_key"], key);
    // Bob has no live endpoint. Alice knows his public profile out of band.
    let bob = Core::open(root.join("bob/db"), "bob")?.me()?;
    let bob_key = bob["peer_key"].as_str().unwrap();
    a.upsert_peer(&bob)?;
    let path = root.join("attachment");
    let payload = vec![42u8; 3075];
    fs::write(&path, &payload)?;
    let msg = a.send_json(&json!({"chat_id":bob_key,"text":"offline","files":[path]}))?;
    let id = msg["msg_id"].as_str().unwrap();
    let file = msg["files"][0]["file_id"].as_str().unwrap();
    net.wake();
    wait("confirmed encrypted storage", || {
        a.outbox(1).unwrap() == json!([])
    })
    .with_context(|| {
        format!(
            "{:?} status={:?}",
            net.status(),
            a.message(id).unwrap()["delivery_status"]
        )
    })?;
    assert_eq!(a.message(id)?["delivery_status"], "placed");
    drop(net);
    // Force actual retrieval from the relay. The sender is unavailable.
    let (b, bnet) = start_client(&root.join("bob"), "bob", port, target, manual)?;
    wait("offline receive", || b.has_message(id).unwrap())?;
    assert_eq!(b.message(id)?["text"], "offline");
    assert_eq!(b.message(id)?["author_key"], a.me()?["peer_key"]);
    if manual {
        request_attachment(&b, &bnet, file)?;
    }
    wait("attachment", || b.file_content(file).is_ok())?;
    assert_eq!(b.file_content(file)?, payload);
    bnet.search(&key)?;
    let hello = b.send(&key, "hello")?;
    let hello_id = hello["msg_id"].as_str().unwrap();
    let relay = root.join("relay");
    let exchange = |request: &str, id: &str, response: &str| -> Result<()> {
        publish(&relay, request, id)?;
        bnet.wake();
        let reply_path = relay.join(response);
        wait("online recipient", || reply_path.exists())?;
        let reply = fs::read_to_string(reply_path)?;
        wait("structured reply", || b.has_message(&reply).unwrap())?;
        let received = b.message(&reply)?;
        assert_eq!(received["text"], response);
        assert_eq!(received["reply_parameters"]["message_id"], id);
        assert_eq!(received["author_key"], key);
        Ok(())
    };
    exchange("message", hello_id, "reply")?;
    let button = b.send_json(&json!({"chat_id":key,"text":"approve","reply_markup":keyboard()}))?;
    exchange("button", button["msg_id"].as_str().unwrap(), "button-reply")?;
    fs::write(root.join("relay/offer"), "")?;
    wait("local transfer offer", || root.join("relay/pair").exists())?;
    let code = fs::read_to_string(root.join("relay/pair"))?;
    let transfer = bnet.request_profile(&code)?;
    assert_eq!(transfer.account(), key);
    assert!(
        bnet.request_profile(&code).is_err(),
        "reused transfer code accepted"
    );
    let new_dir = root.join("replica");
    let replica = transfer.apply_to_new(new_dir.join("db"))?;
    let replica = Arc::new(if manual {
        replica.with_manual_downloads()
    } else {
        replica
    });
    assert_eq!(replica.message(hello_id)?["text"], "hello");
    assert_eq!(b.message(id)?["text"], "offline");
    assert_eq!(b.me()?["peer_key"], bob_key);
    bnet.stop();
    fs::write(root.join("relay/received"), "")?;
    wait("new private record", || {
        root.join("relay/post-pair").exists()
    })?;
    let post = fs::read_to_string(root.join("relay/post-pair"))?;
    let rnet = Network::start(replica.clone(), config(&new_dir, port, false)?, target)?;
    wait("device synchronization", || {
        replica.has_message(&post).unwrap()
    })?;
    let update = replica.message(&post)?;
    assert_eq!(update["text"], "sync after pairing");
    let file = update["files"][0]["file_id"].as_str().unwrap();
    if manual {
        request_attachment(&replica, &rnet, file)?;
    }
    wait("private attachment", || replica.file_content(file).is_ok())?;
    assert_eq!(replica.file_content(file)?, [17; 1537]);
    assert!(replica.chunk(file, 0)?.is_null());
    assert!(!b.has_message(&post)?);
    rnet.stop();
    Ok(())
}

#[test]
#[ignore = "requires MUNINN_TEST_BINARY and loopback TCP"]
fn first_login_receives_account_without_existing_profile() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (_server, port, address) = muninn::server(root)?;
    let (author, net) = client(&root.join("source"), "source", port, &address)?;
    let note = author.send(huginn_core::SAVED_MESSAGES, "со старого устройства")?;
    let first = root.join("first");
    let path = config(&first.join("rns"), port, false)?;
    let code = net.pairing_code()?;
    let incoming = Network::request_first_profile(&path, &address, &code)?;
    let db = first.join("huginn.db");
    assert!(!db.exists());
    let restored = Arc::new(incoming.apply_to_new(&db)?);
    assert_eq!(restored.me()?["peer_key"], author.me()?["peer_key"]);
    assert_eq!(
        restored.message(note["msg_id"].as_str().unwrap())?["text"],
        note["text"]
    );
    let network = Network::start(restored, &path, &address)?;
    wait("reconnect after first login", || {
        network.status()["connected"] == true
    })?;
    Ok(())
}
