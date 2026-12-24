use super::*;

fn get(db: &Connection, key: &str) -> Result<Option<String>> {
    Ok(db
        .query_row("SELECT value FROM config_values WHERE name=?", [key], |r| {
            r.get(0)
        })
        .optional()?)
}

pub(super) fn put(db: &Connection, key: &str, value: &str) -> Result<()> {
    db.execute("INSERT INTO config_values(name,value) VALUES (?,?) ON CONFLICT(name) DO UPDATE SET value=excluded.value",[key,value])?;
    Ok(())
}

pub(super) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.trim() == name
        && !name.contains(':')
        && !name.chars().any(char::is_control)
}

pub(super) fn initialize(db: &Connection, username: &str) -> Result<KeyFile> {
    let keys = match get(db, "crypto_keys")? {
        Some(raw) => KeyFile::parse(&raw)?,
        None => {
            let history:bool = db.query_row("SELECT EXISTS(SELECT 1 FROM messages) OR EXISTS(SELECT 1 FROM group_chats) OR EXISTS(SELECT 1 FROM pending_chunks)",[], |r|r.get(0))?;
            ensure!(!history, "profile has data but no account keys");
            let keys = KeyFile::generate();
            put(db, "crypto_keys", &serde_json::to_string(&keys)?)?;
            keys
        }
    };
    keys.validate()?;
    if get(db, "username")?.unwrap_or_default().is_empty() {
        let login = if username.trim().is_empty() {
            id()
        } else {
            username.trim().to_owned()
        };
        ensure!(valid_name(&login), "invalid login");
        put(db, "username", &login)?;
    }
    for (key, value) in [
        ("chunk_ttl", "1w"),
        ("peer_flag", "thin"),
        ("muninn_servers", "[]"),
    ] {
        if get(db, key)?.is_none() {
            put(db, key, value)?;
        }
    }
    Ok(keys)
}

pub(super) fn ttl(db: &Connection) -> Result<i64> {
    match get(db, "chunk_ttl")?.as_deref() {
        Some("1d") => Ok(86_400),
        Some("1w") => Ok(604_800),
        Some("1m") => Ok(2_592_000),
        _ => bail!("invalid configured TTL"),
    }
}

impl Core {
    pub(super) fn profile(&self, db: &Connection) -> Result<Value> {
        let login = get(db, "username")?.context("missing username")?;
        let key = self.keys.account_key(&login);
        let device = get(db, "peer_id")?.unwrap_or_default();
        Ok(
            json!({"id":device, "peer_id":device, "peer_key":key,"login":login,"username":login,
            "signature_key":self.keys.sign_public,"encryption_key":self.keys.enc_public}),
        )
    }

    pub fn me(&self) -> Result<Value> {
        self.profile(&*self.db()?)
    }
    pub fn identity(&self) -> Result<Value> {
        self.me()
    }

    pub fn set_peer_id(&self, device: &str) -> Result<Value> {
        ensure!(
            !device.is_empty() && !device.contains([':', '\0']),
            "invalid device ID"
        );
        self.write(|db| {
            put(db, "peer_id", device)?;
            self.profile(db)
        })
    }

    pub fn config(&self) -> Result<Value> {
        let db = self.db()?;
        let mut result = json!({"db_path":db.path().unwrap_or_default()});
        for key in [
            "username",
            "rns_config",
            "peer_id",
            "muninn",
            "chunk_ttl",
            "peer_flag",
        ] {
            result[key] = Value::String(get(&db, key)?.unwrap_or_default());
        }
        let servers = parse(get(&db, "muninn_servers")?.unwrap_or_default())?;
        result["muninn_servers"] = if servers.is_null() {
            json!([])
        } else {
            servers
        };
        Ok(result)
    }

    pub fn save_config(&self, options: &Value) -> Result<Value> {
        self.write(|db| {
            ensure!(options.is_object(),"expected configuration");
            for key in ["username","rns_config","muninn","chunk_ttl","peer_flag","muninn_servers"] {
                let Some(v)=options.get(key) else { continue; };
                if key=="muninn_servers" {
                    let servers=v.as_array().context("expected muninn_servers array")?;
                    ensure!(servers.len()<=16 && servers.iter().all(|server| server.as_str().is_some_and(valid_address)), "invalid directory list");
                    put(db,key,&v.to_string())?;
                    continue;
                }
                let s=v.as_str().context("expected a string")?;
                ensure!(!s.contains('\0'),"invalid setting");
                match key {
                    "username" => {
                        ensure!(valid_name(s),"invalid login");
                        if get(db,key)?.as_deref()!=Some(s) {
                            let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM messages) OR EXISTS(SELECT 1 FROM pending_chunks) OR EXISTS(SELECT 1 FROM group_chats)",[], |r|r.get(0))?;
                            ensure!(!active,"use a separate profile to change an active account");
                        }
                    }
                    "muninn"=>ensure!(s.is_empty() || valid_address(s),"invalid Muninn address"),
                    "chunk_ttl"=>ensure!(matches!(s,"1d"|"1w"|"1m"),"invalid TTL"),
                    "peer_flag"=>ensure!(matches!(s,"thin"|"thick"|"very_thick"),"invalid peer flag"),
                    _=>{}
                }
                put(db,key,s)?;
            }
            Ok(ok())
        })
    }

    pub fn upsert_peer(&self, p: &Value) -> Result<Value> {
        let sig = required(p, "signature_key")?;
        let raw_login = required(p, "login")?;
        let login = raw_login
            .strip_suffix(&format!(":{sig}"))
            .unwrap_or(raw_login);
        ensure!(
            valid_name(login) && STANDARD.decode(sig)?.len() == 32,
            "invalid peer key"
        );
        let key = format!("{login}:{sig}");
        let enc = text(p, "encryption_key");
        ensure!(
            enc.is_empty() || STANDARD.decode(enc)?.len() == 32,
            "invalid encryption key"
        );
        let fake = p["is_fake"].as_bool().unwrap_or(false);
        ensure!(!fake, "use a group invitation");
        self.write(|db| {
            db.execute("INSERT INTO stored_peers(login,peer_id,encryption_key,signature_key,last_seen,is_fake)
                VALUES (?,?,?,?,?,0) ON CONFLICT(login,signature_key) DO UPDATE SET
                peer_id=excluded.peer_id, encryption_key=coalesce(nullif(excluded.encryption_key,''),stored_peers.encryption_key),
                last_seen=excluded.last_seen",params![login,key,enc,sig,now()])?;
            let device=text(p,"id");
            let mut ids:Vec<String> = p.get("IDS").and_then(|v|serde_json::from_value(v.clone()).ok()).unwrap_or_default();
            if !device.is_empty() && !ids.iter().any(|id| id==device) { ids.push(device.into()); }
            if !ids.is_empty() {
                let primary=if device.is_empty() {&ids[0]} else {device};
                let seconds=p["ttl_seconds"].as_i64().unwrap_or_default().clamp(0,86_400);
                db.execute("INSERT OR REPLACE INTO routes VALUES (?,?,?,?,unixepoch())",
                    params![key,primary,serde_json::to_string(&ids)?,seconds])?;
            }
            lookup(db,&key)
        })
    }

    pub fn peer(&self, key: &str) -> Result<Value> {
        lookup(&*self.db()?, key)
    }

    pub fn peers(&self) -> Result<Value> {
        let db = self.db()?;
        let me = self.profile(&db)?;
        collect_values(
            &db,
            &format!("{PEERS} WHERE p.is_fake=0 AND p.peer_id<>? ORDER BY julianday(profile_timestamp(p.last_seen)) DESC"),
            [text(&me, "peer_key")],
        )
    }

    pub fn search_peers(&self, query: &str) -> Result<Value> {
        let query = query.trim().to_lowercase();
        let mut peers = self.peers()?;
        if let Some(list) = peers.as_array_mut() {
            list.retain(|p| {
                ["peer_key", "custom_name"]
                    .iter()
                    .any(|key| text(p, key).to_lowercase().contains(&query))
            });
        }
        Ok(peers)
    }

    pub fn rename_peer(&self, key: &str, name: &str) -> Result<Value> {
        let name = name.trim();
        ensure!(
            key.split_once(':')
                .is_some_and(|(login, sig)| valid_name(login)
                    && !sig.is_empty()
                    && !sig.contains(':'))
                && name.chars().count() <= 128,
            "invalid contact name or key"
        );
        self.db()?.execute("INSERT INTO peer_names(peer_key,name,updated_at,state_updated_at) VALUES (?1,?2,?3,?3)
        ON CONFLICT(peer_key) DO UPDATE SET name=excluded.name,updated_at=max(updated_at+1,excluded.updated_at),state_updated_at=excluded.state_updated_at",params![key,name,micros()])?;
        Ok(ok())
    }
}

fn valid_address(s: &str) -> bool {
    s.strip_prefix("rns://").is_some_and(|address| {
        address.len() == 32 && address.bytes().all(|b| b.is_ascii_hexdigit())
    })
}

const PEERS: &str = "SELECT json_object(
    'login',p.login,'peer_key',p.peer_id,'signature_key',p.signature_key,'encryption_key',p.encryption_key,
    'id',coalesce(r.device,''),'IDS',json(coalesce(r.ids,'[]')),'last_seen',profile_timestamp(p.last_seen),'ttl_seconds',coalesce(r.ttl,0),
    'online',json(CASE WHEN r.seen+r.ttl>unixepoch() THEN 'true' ELSE 'false' END),
    'custom_name',coalesce(n.name,'')) FROM stored_peers p
    LEFT JOIN peer_names n ON n.peer_key=p.peer_id LEFT JOIN routes r ON r.peer_key=p.peer_id";

pub(super) fn lookup(db: &Connection, key: &str) -> Result<Value> {
    let raw: Option<String> = db
        .query_row(
            &format!("{PEERS} WHERE p.is_fake=0 AND p.peer_id=?"),
            [key],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(s) = raw {
        return parse(s);
    }
    let raw:Option<String>=db.query_row("SELECT json_object('id',uid,'login',uid,'name',name,'peer_key',uid||':'||sign_public,
        'signature_key',sign_public,'encryption_key',enc_public,'is_fake',json('true')) FROM group_chats WHERE uid=?1 OR uid||':'||sign_public=?1",[key],|r|r.get(0)).optional()?;
    Ok(raw.map(parse).transpose()?.unwrap_or(Value::Null))
}
