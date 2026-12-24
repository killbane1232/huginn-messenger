use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::env;
use std::path::PathBuf;

pub struct Options {
    pub db: PathBuf,
    pub username: String,
    pub settings: Value,
    pub connection: Option<(String, PathBuf)>,
    pub auto_accept: bool,
}

const HELP: &str = "huginn-cli [--stdio] [--db PATH] [--username NAME]
           [--chunk-ttl 1d|1w|1m] [--peer-flag thin|thick|very_thick]
           [--offline | --muninn rns://DESTINATION --rns-config PATH/config]
           [--muninn-servers ADDR,ADDR] [--auto-accept-group-invites=false]

One JSON request per line on stdin. The default database is huginn-rust.db.
Networking requires a destination and configuration. --offline ignores
MUNINN_ADDR and MUNINN_SERVERS. See crates/cli/README.md for the operations.";

pub fn parse() -> Result<Option<Options>> {
    let mut args = env::args().skip(1);
    let mut db = PathBuf::from("huginn-rust.db");
    let mut username = String::new();
    let mut server = env::var("MUNINN_ADDR").unwrap_or_default();
    let mut alternatives = env::var("MUNINN_SERVERS").ok();
    let mut config = PathBuf::new();
    let mut settings = json!({});
    let mut auto_accept = true;
    let mut offline = false;
    while let Some(arg) = args.next() {
        let flag = arg
            .strip_prefix("--")
            .or_else(|| arg.strip_prefix('-'))
            .context("expected option")?;
        let (key, value) = flag
            .split_once('=')
            .map_or((flag, None), |(k, v)| (k, Some(v)));
        let mut read = || {
            value
                .map(str::to_owned)
                .or_else(|| args.next())
                .with_context(|| format!("missing --{key} value"))
        };
        let enabled = || {
            value
                .unwrap_or("true")
                .parse::<bool>()
                .with_context(|| format!("expected --{key}=true or false"))
        };
        match key {
            "h" | "help" => {
                println!("{HELP}");
                return Ok(None);
            }
            "db" => db = PathBuf::from(read()?),
            "username" => username = read()?,
            "chunk-ttl" => settings["chunk_ttl"] = read()?.to_lowercase().into(),
            "peer-flag" => settings["peer_flag"] = read()?.into(),
            "muninn" => server = read()?,
            "rns-config" => config = PathBuf::from(read()?),
            "muninn-servers" => alternatives = Some(read()?),
            "auto-accept-group-invites" => auto_accept = enabled()?,
            "offline" => offline = enabled()?,
            "stdio" => ensure!(enabled()?, "only stdio mode is supported"),
            _ => bail!("unknown option --{key}"),
        }
    }
    ensure!(!db.as_os_str().is_empty(), "expected database path");
    let server = server.trim().to_ascii_lowercase();
    let connection = if offline || (server.is_empty() && config.as_os_str().is_empty()) {
        None
    } else {
        ensure!(!server.is_empty(), "missing --muninn destination");
        ensure!(
            config.file_name().is_some_and(|x| x == "config") && config.is_file(),
            "expected --rns-config pointing to an existing file named config"
        );
        settings["rns_config"] = json!(config);
        settings["muninn"] = json!(server);
        if let Some(raw) = alternatives {
            let mut other = Vec::new();
            for entry in raw.split(',').map(|s| s.trim().to_ascii_lowercase()) {
                if !entry.is_empty() && entry != server && !other.contains(&entry) {
                    other.push(entry);
                }
            }
            settings["muninn_servers"] = json!(other);
        }
        Some((server, config))
    };
    Ok(Some(Options {
        db,
        username,
        settings,
        connection,
        auto_accept,
    }))
}
