//! Muninn's application protocol is an HTTP-shaped JSON RPC over /muninn/v1.
//! The Body field contains bytes encoded as standard padded Base64.
use crate::{rns, Runtime};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

pub(super) fn escape(s: &str) -> String {
    let mut result = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            result.push(b as char)
        } else {
            result.push_str(&format!("%{b:02X}"))
        }
    }
    result
}
pub(super) fn string<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("Missing {k}"))
}
pub(super) fn array(v: &Value) -> Result<&[Value]> {
    if v.is_null() {
        return Ok(&[]);
    }
    Ok(v.as_array().context("Expected JSON array")?)
}

pub(super) struct Response {
    pub status: u64,
    header: Value,
    body: Vec<u8>,
}
impl Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.header
            .as_object()?
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))?
            .1[0]
            .as_str()
    }
    pub fn value(&self) -> Result<Value> {
        ensure!(
            (200..300).contains(&self.status),
            "Muninn status {}",
            self.status
        );
        if self.body.is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_slice(&self.body)?)
    }
}

impl Runtime {
    pub fn rpc(&self, path: &str, body: Option<&Value>) -> Result<Response> {
        ensure!(
            path.starts_with('/') && path.len() <= 8192,
            "Invalid RPC path"
        );
        let method = if body.is_some() { "POST" } else { "GET" };
        let payload = if let Some(value) = body {
            let data = serde_json::to_vec(value)?;
            ensure!(data.len() <= 2 << 20, "Request body too large");
            Value::String(STANDARD.encode(data))
        } else {
            Value::Null
        };
        let raw = serde_json::to_vec(&json!({"Method":method,"URI":path,"Body":payload}))?;
        let result = self
            .node
            .call(&self.server, "/muninn/v1", &raw, 30_000)
            .context("Muninn RPC")?;
        let reply: Value = serde_json::from_slice(&result)?;
        Ok(Response {
            status: reply["Status"].as_u64().context("Invalid Muninn status")?,
            header: reply["Header"].clone(),
            body: STANDARD.decode(reply["Body"].as_str().unwrap_or_default())?,
        })
    }
    pub fn post(&self, path: &str, body: &Value) -> Result<()> {
        let response = self.rpc(path, Some(body))?;
        ensure!(
            (200..300).contains(&response.status),
            "Muninn status {}",
            response.status
        );
        Ok(())
    }
    pub fn get(&self, path: &str) -> Result<Value> {
        self.rpc(path, None)?.value()
    }
    pub fn records(&self, base: &str) -> Result<Vec<Value>> {
        let mut result = Vec::new();
        let mut etag = None;
        loop {
            let page = self.rpc(&format!("{base}offset={}", result.len()), None)?;
            let list = page.value()?;
            let items = array(&list)?;
            let version = page.header("ETag");
            if !result.is_empty() {
                ensure!(etag.as_deref() == version, "Manifest changed during paging");
            }
            ensure!(
                result.len() + items.len() <= 100_000,
                "Too many directory rows"
            );
            result.extend_from_slice(items);
            let Some(next) = page.header("X-Muninn-Next-Offset") else {
                return Ok(result);
            };
            ensure!(
                !items.is_empty() && version.is_some() && next == result.len().to_string(),
                "Invalid manifest continuation"
            );
            etag = version.map(str::to_owned);
        }
    }
    pub fn lookup(&self, key: &str) -> Result<Value> {
        let (login, sign) = split_key(key)?;
        let peers = self.get(&format!(
            "/api/v1/keys/{}?signature={}",
            escape(login),
            escape(sign)
        ))?;
        let mut matches = Vec::new();
        for p in array(&peers)? {
            if peer_key(p).as_deref().ok() == Some(key)
                && rns::address(p["id"].as_str().unwrap_or_default()).is_ok()
            {
                matches.push(p.clone());
            }
        }
        let mut peer = matches.first().cloned().context("Recipient not found")?;
        peer["login"] = login.into();
        peer["IDS"] = Value::Array(matches.iter().map(|p| p["id"].clone()).collect());
        self.core.upsert_peer(&peer)?;
        self.changed();
        Ok(peer)
    }
}

pub(super) fn split_key(key: &str) -> Result<(&str, &str)> {
    let (login, sign) = key
        .split_once(':')
        .context("Expected login:signature_key")?;
    ensure!(
        !login.is_empty()
            && !login.contains(['\n', '\r', '/'])
            && STANDARD.decode(sign)?.len() == 32,
        "Invalid peer key"
    );
    Ok((login, sign))
}
pub(super) fn peer_key(peer: &Value) -> Result<String> {
    ensure!(peer["is_fake"] != true, "Expected a user");
    let sign = string(peer, "signature_key")?;
    let login = string(peer, "login")?;
    let name = login.strip_suffix(&format!(":{sign}")).unwrap_or(login);
    let key = format!("{name}:{sign}");
    split_key(&key)?;
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn escapes_key() {
        assert_eq!(escape("a +/=:☃"), "a%20%2B%2F%3D%3A%E2%98%83");
        let sign = STANDARD.encode([1; 32]);
        let key = format!("name:{sign}");
        assert_eq!(
            peer_key(&json!({"login":key,"signature_key":sign})).unwrap(),
            key
        );
        assert!(peer_key(&json!({"login":"a:b","signature_key":sign})).is_err());
        assert!(peer_key(&json!({"login":"name","signature_key":sign,"is_fake":true})).is_err());
    }
}
