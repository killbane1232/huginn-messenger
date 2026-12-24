//! A cold start with just two ordinary client processes. No storage peer.
#[path = "../../../tests/muninn.rs"]
mod muninn;
use anyhow::{ensure, Context, Result};
use muninn::{config, wait, Running};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::{thread, time::Duration};

struct Client {
    process: Running,
    replies: Receiver<String>,
}
impl Client {
    fn new(root: &Path, name: &str, port: u16, server: &str) -> Result<Self> {
        let dir = root.join(name);
        let cfg = config(&dir, port, false)?;
        let mut process = Running(
            Command::new(env!("CARGO_BIN_EXE_huginn-cli"))
                .current_dir(&dir)
                .env_remove("MUNINN_SERVERS")
                .args([
                    "--stdio",
                    "--username",
                    name,
                    "--db",
                    "test.db",
                    "--peer-flag",
                    "thin",
                    "--muninn",
                    &format!("rns://{server}"),
                    "--rns-config",
                ])
                .arg(cfg)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?,
        );
        let out = process.0.stdout.take().context("missing stdout")?;
        let (tx, rx) = channel();
        thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let mut client = Self {
            process,
            replies: rx,
        };
        client.call(json!({"op":"info"}))?;
        wait(name, || {
            client
                .call(json!({"op":"info"}))
                .is_ok_and(|v| v["connected"] == true)
        })?;
        Ok(client)
    }
    fn call(&mut self, req: Value) -> Result<Value> {
        let input = self.process.0.stdin.as_mut().context("missing stdin")?;
        writeln!(input, "{req}")?;
        input.flush()?;
        let res: Value =
            serde_json::from_str(&self.replies.recv_timeout(Duration::from_secs(40))?)?;
        ensure!(res["error"].is_null(), "{}", res["error"]);
        Ok(res["result"].clone())
    }
    fn contains(&mut self, key: &Value, id: &Value, text: &str) -> bool {
        self.call(json!({"op":"history","to":key})).is_ok_and(|v| {
            v.as_array().is_some_and(|messages| {
                messages
                    .iter()
                    .any(|m| m["msg_id"] == *id && m["text"] == text)
            })
        })
    }
}
#[test]
#[ignore = "requires MUNINN_TEST_BINARY and loopback TCP"]
fn direct_message_edit_and_group() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (_server, port, addr) = muninn::server(dir.path())?;
    let mut alice = Client::new(dir.path(), "alice", port, &addr)?;
    let mut bob = Client::new(dir.path(), "bob", port, &addr)?;
    let a = alice.call(json!({"op":"info"}))?["key"].clone();
    let b = bob.call(json!({"op":"info"}))?["key"].clone();
    let sent = alice.call(json!({"op":"send","to":b,"text":"Привет"}))?;
    let id = &sent["message_id"];
    wait("first message", || bob.contains(&a, id, "Привет"))?;
    alice.call(json!({"op":"edit","edit":{"message_id":id,"text":"Исправление"}}))?;
    wait("edit", || bob.contains(&a, id, "Исправление"))?;
    let group = alice.call(json!({"op":"group-create","text":"Тест"}))?;
    alice.call(json!({"op":"group-invite","group":group["uid"],"to":b}))?;
    wait("group", || {
        bob.call(json!({"op":"groups"})).is_ok_and(|v| {
            v.as_array()
                .is_some_and(|groups| groups.iter().any(|g| g["uid"] == group["uid"]))
        })
    })?;
    Ok(())
}
