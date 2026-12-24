use crate::Client;
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{BufRead, Read, Write};

const MAX_LINE: u64 = 1 << 20;

#[derive(Default, Deserialize)]
#[serde(default)]
struct Request {
    op: String,
    to: String,
    text: String,
    files: Option<Vec<String>>,
    ttl: i64,
    edit: Value,
    reply_parameters: Value,
    reply_markup: Value,
    group: String,
    message_id: String,
    accept: Option<bool>,
}

pub fn serve(client: &Client, mut input: impl BufRead, mut output: impl Write) -> Result<()> {
    let mut buffer = Vec::new();
    loop {
        buffer.clear();
        let size = input
            .by_ref()
            .take(MAX_LINE + 1)
            .read_until(b'\n', &mut buffer)?;
        if size == 0 {
            return Ok(());
        }
        let reply = if size as u64 > MAX_LINE {
            if buffer.last() != Some(&b'\n') {
                input.skip_until(b'\n')?;
            }
            json!({"id":"","result":null,"error":"request exceeds 1 MiB"})
        } else {
            handle(client, &buffer)
        };
        serde_json::to_writer(&mut output, &reply)?;
        output.write_all(b"\n")?;
        output.flush()?;
    }
}

fn handle(client: &Client, input: &[u8]) -> Value {
    let mut reply = json!({"id":"","result":null});
    let result = (|| -> Result<Value> {
        let request: Value = serde_json::from_slice(input)?;
        if !request["id"].is_null() {
            reply["id"] = json!(request["id"].as_str().context("expected string id")?);
        }
        let req: Request = serde_json::from_value(request)?;
        let result = dispatch(client, req)?;
        // A failed send is persisted. Keep its ID and status in
        // result even when the response also contains an error.
        if result["status"] == "failed" {
            if let Some(err) = result["error"]
                .as_str()
                .or_else(|| result["send_error"].as_str())
            {
                let uid = result["message_id"].as_str().unwrap_or_default();
                reply["error"] = json!(format!("send {uid}: {err}"));
            }
        }
        Ok(result)
    })();
    match result {
        Ok(value) => reply["result"] = value,
        Err(err) => reply["error"] = json!(err.to_string()),
    }
    reply
}

fn dispatch(client: &Client, req: Request) -> Result<Value> {
    let core = &client.core;
    let result = match req.op.as_str() {
        "info" => {
            let me = core.me()?;
            let config = core.config()?;
            let mut cfg = json!({});
            for key in [
                "username",
                "muninn",
                "chunk_ttl",
                "peer_flag",
                "peer_id",
                "rns_config",
                "muninn_servers",
            ] {
                if matches!(key, "peer_id" | "rns_config") && config[key] == "" {
                    continue;
                }
                if key == "muninn_servers" && config[key].as_array().is_none_or(Vec::is_empty) {
                    continue;
                }
                cfg[key] = config[key].clone();
            }
            let connected = client
                .network
                .as_ref()
                .is_some_and(|n| n.status()["connected"] == true);
            json!({"peer_id":me["peer_id"],"key":me["peer_key"],"config":cfg,"connected":connected})
        }
        "peers" => core.search_peers(&req.text)?,
        "send" => {
            client.resolve_recipient(&req.to)?;
            let m = core.send_json(&json!({
                "chat_id":req.to, "text":req.text, "files":req.files, "ttl_seconds":req.ttl,
                "reply_parameters":req.reply_parameters, "reply_markup":req.reply_markup
            }))?;
            send_result(m, false)
        }
        "edit" => core.edit_json(&req.edit)?,
        "history" => {
            // Core pages newest first. The legacy stdio endpoint returns the
            // complete visible conversation in chronological order.
            let mut history = Vec::new();
            let mut cursor = Value::Null;
            loop {
                let mut page = core.history(&req.to, 500, Some(&cursor))?;
                history.append(
                    page["messages"]
                        .as_array_mut()
                        .context("invalid history page")?,
                );
                if page["has_more"] != true {
                    break;
                }
                cursor = page["next_cursor"].take();
                ensure!(cursor.is_string(), "invalid history cursor");
            }
            history.reverse();
            Value::Array(history)
        }
        "groups" => {
            let groups = core.groups()?;
            Value::Array(
                groups
                    .as_array()
                    .context("invalid groups")?
                    .iter()
                    .map(summary)
                    .collect(),
            )
        }
        "group-invitations" => core.invitations()?,
        "group-respond" => {
            ensure!(!req.message_id.is_empty(), "invalid_request");
            core.respond_invitation(&req.message_id, req.accept.context("invalid_request")?)?
        }
        "chunk-count" => json!(core.stored_chunk_count(&req.group)?),
        "group-create" => summary(&core.create_group(&req.text)?),
        "group-invite" => {
            client.resolve_recipient(&req.to)?;
            send_result(core.invite(&req.group, &req.to)?, true)
        }
        op => bail!("unknown operation {op:?}"),
    };
    if matches!(
        req.op.as_str(),
        "send" | "edit" | "group-respond" | "group-create" | "group-invite"
    ) {
        client.wake();
    }
    Ok(result)
}

fn summary(g: &Value) -> Value {
    json!({"uid":g["uid"],"name":g["name"],"created_at":g["created_at"]})
}

fn send_result(message: Value, invite: bool) -> Value {
    let mut result =
        json!({"message_id":message["msg_id"],"status":if invite {"ok"} else {"queued"}});
    if let Some(error) = message["send_error"].as_str().filter(|e| !e.is_empty()) {
        result["status"] = json!("failed");
        if invite {
            result["error"] = json!(error);
        } else {
            result["send_error"] = json!(error);
        }
    }
    if !invite {
        result["message"] = message;
    }
    result
}
