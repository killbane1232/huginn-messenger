use super::*;

pub(super) fn migrate(db: &Connection) -> Result<()> {
    use sha2::{Digest, Sha256};
    let (tables, versioned): (i64, bool) = db.query_row(
        "SELECT count(*), coalesce(max(name='schema_version'),0) FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",
        [], |r| Ok((r.get(0)?, r.get(1)?)))?;
    ensure!(tables == 0 || versioned, "not a Huginn database");
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_version (
        id TEXT PRIMARY KEY, author TEXT NOT NULL, description TEXT NOT NULL DEFAULT '',
        applied_at INTEGER NOT NULL, checksum TEXT NOT NULL DEFAULT '')",
    )?;
    let count = usize::try_from(db.query_row(
        "SELECT count(*) FROM schema_version",
        [],
        |row| row.get::<_, i64>(0),
    )?)?;
    ensure!(count <= MIGRATIONS.len(), "newer database version");
    for (index, &(id, desc, script)) in MIGRATIONS.iter().enumerate() {
        let applied: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM schema_version WHERE id=?)",
            [id],
            |r| r.get(0),
        )?;
        ensure!(
            applied == (index < count),
            "unknown or incomplete schema migration at {id}"
        );
        if applied && !needs_repair(db, id)? {
            continue;
        }
        let sql = resume(db, id, script.trim())?;
        db.execute_batch(&sql)
            .with_context(|| format!("migration {id}"))?;
        if id == "028" {
            groups::redact_legacy(db)?;
        }
        if applied {
            continue;
        }
        let digest = format!("{:x}", Sha256::digest(script.trim().as_bytes()));
        db.execute(
            "INSERT INTO schema_version VALUES (?,'muninn',?,unixepoch(),?)",
            params![id, desc, &digest[..16]],
        )?;
    }
    Ok(())
}

// Some early versions recorded a partially applied migration on seeing a
// duplicate column. Only replay repairs whose missing step can be observed.
// In particular, never repeat 011's reset of placement acknowledgements.
fn needs_repair(db: &Connection, id: &str) -> Result<bool> {
    let query = match id {
        "002" => "SELECT EXISTS(SELECT 1 FROM pragma_table_info('chunks') WHERE name='created_at')
            AND (NOT EXISTS(SELECT 1 FROM pragma_table_info('chunks') WHERE name='ttl_seconds')
            OR NOT EXISTS(SELECT 1 FROM pragma_table_info('pending_chunks') WHERE name='ttl_seconds'))",
        "010" => "SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='state_updated_at')
            AND NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_messages_state_updated_at')",
        "012" => "SELECT count(*) IN (1,2) FROM pragma_table_info('file_downloads')
            WHERE name IN ('cancelled_at','filename','total_chunks')",
        _ => return Ok(false),
    };
    Ok(db.query_row(query, [], |r| r.get(0))?)
}

// Only recognize the fixed DDL forms from our embedded historical migrations.
// Never parse or execute SQL obtained from the profile.
fn resume(db: &Connection, id: &str, script: &str) -> Result<String> {
    let mut sql = script.to_owned();
    match id {
        "002" | "006" | "010" | "011" | "012" => {
            for line in script.lines().filter(|s| s.starts_with("ALTER TABLE ")) {
                let words: Vec<_> = line
                    .trim_end_matches(';')
                    .split_ascii_whitespace()
                    .collect();
                let ["ALTER", "TABLE", table, "ADD", "COLUMN", column, ty, rest @ ..] =
                    words.as_slice()
                else {
                    bail!("unexpected migration syntax in {id}");
                };
                let default = rest
                    .iter()
                    .position(|v| *v == "DEFAULT")
                    .map_or("", |index| rest[index + 1]);
                let compatible:Option<bool>=db.query_row(
                    "SELECT upper(type)=? AND \"notnull\"=? AND pk=0 AND hidden=0
                       AND coalesce(upper(dflt_value),'')=? FROM pragma_table_xinfo(?) WHERE name=? COLLATE NOCASE",
                    params![ty,rest.starts_with(&["NOT","NULL"]),default,table,column], |r|r.get(0)
                ).optional()?;
                match compatible {
                    Some(false) => bail!("incompatible column {table}.{column}"),
                    Some(true) => sql = sql.replacen(line, "", 1),
                    None if id == "002" && *column == "ttl_seconds" => {
                        sql.push_str(&format!("\nUPDATE {table} SET ttl_seconds=31536000,created_at=CURRENT_TIMESTAMP;"));
                    }
                    None if id == "002" && *column == "created_at" => {
                        let populated: bool =
                            db.query_row("SELECT EXISTS(SELECT 1 FROM chunks)", [], |r| r.get(0))?;
                        if populated {
                            // SQLite refuses a nonconstant default on populated tables.
                            sql=sql.replacen("DEFAULT CURRENT_TIMESTAMP;", "DEFAULT '1970-01-01 00:00:00';\nUPDATE chunks SET created_at=CURRENT_TIMESTAMP;",1);
                        }
                    }
                    None => {}
                }
            }
        }
        "015" | "016" | "017" | "019" | "020" | "022" => {
            for line in script.lines().filter(|s| s.starts_with("CREATE ")) {
                let body = line.strip_prefix("CREATE ").unwrap();
                let (kind, rest) = body.split_once(' ').context("invalid CREATE statement")?;
                let name = rest
                    .strip_prefix("IF NOT EXISTS ")
                    .unwrap_or(rest)
                    .split([' ', '('])
                    .next()
                    .context("missing object name")?;
                let Some(ddl) = db
                    .query_row(
                        "SELECT sql FROM sqlite_schema WHERE name=? COLLATE NOCASE",
                        [name],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()?
                else {
                    continue;
                };
                let prefix = format!("CREATE {kind} {name}");
                let tail = ddl
                    .strip_prefix(&prefix)
                    .context("incompatible schema object")?;
                let start = line.split_once(name).context("missing object name")?.0;
                let original = format!("{start}{name}{tail};");
                ensure!(sql.contains(&original), "incompatible schema object {name}");
                sql = sql.replacen(&original, "", 1);
            }
        }
        "018" => sql = sql.replacen("DROP TRIGGER ", "DROP TRIGGER IF EXISTS ", 1),
        _ => {}
    }
    Ok(sql)
}
