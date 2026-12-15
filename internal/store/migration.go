package store

import (
	"crypto/sha256"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"log"
	"regexp"
	"sort"
	"strings"
	"time"
)

//go:embed migrations/sqlite
var migrationsFS embed.FS

type Migration struct {
	ID          string
	Author      string
	Description string
	SQLite      string
}

var migrations []Migration

func init() {
	var err error
	migrations, err = loadMigrations()
	if err != nil {
		panic(fmt.Sprintf("load migrations: %v", err))
	}
}

func parseMigrationFile(name string) (id, desc string) {
	name = strings.TrimSuffix(name, ".sql")
	idx := strings.IndexByte(name, '_')
	if idx < 0 {
		return "", ""
	}
	id = name[:idx]
	desc = strings.ReplaceAll(name[idx+1:], "_", " ")
	return
}

func loadMigrations() ([]Migration, error) {
	entries, err := fs.ReadDir(migrationsFS, "migrations/sqlite")
	if err != nil {
		return nil, fmt.Errorf("read sqlite migrations: %w", err)
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	var result []Migration
	for _, e := range entries {
		name := e.Name()
		id, desc := parseMigrationFile(name)
		if id == "" {
			log.Printf("migration: skip invalid filename %q", name)
			continue
		}

		sqliteSQL, err := migrationsFS.ReadFile("migrations/sqlite/" + name)
		if err != nil {
			return nil, fmt.Errorf("read sqlite/%s: %w", name, err)
		}

		result = append(result, Migration{
			ID:          id,
			Author:      "muninn",
			Description: desc,
			SQLite:      strings.TrimSpace(string(sqliteSQL)),
		})
	}

	return result, nil
}

func checksum(m Migration) string {
	h := sha256.Sum256([]byte(m.SQLite))
	return fmt.Sprintf("%x", h[:8])
}

func schemaVersionTable() string {
	return `CREATE TABLE IF NOT EXISTS schema_version (
		id TEXT PRIMARY KEY,
		author TEXT NOT NULL,
		description TEXT NOT NULL DEFAULT '',
		applied_at INTEGER NOT NULL,
		checksum TEXT NOT NULL DEFAULT ''
	)`
}

func runMigrations(db *sql.DB) error {
	if _, err := db.Exec(schemaVersionTable()); err != nil {
		return fmt.Errorf("create schema_version: %w", err)
	}

	for _, m := range migrations {
		if m.SQLite == "" {
			continue
		}
		if err := applyMigration(db, m); err != nil {
			return fmt.Errorf("migration %s: %w", m.ID, err)
		}
	}
	return nil
}

func applyMigration(db *sql.DB, m Migration) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var applied bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM schema_version WHERE id = ?)", m.ID).Scan(&applied); err != nil {
		return fmt.Errorf("read schema_version: %w", err)
	}
	if applied {
		repair, err := needsLegacyRepair(tx, m.ID)
		if err != nil || !repair {
			return err
		}
	}
	log.Printf("Migration %s: %s", m.ID, m.Description)
	script, err := resumeMigration(tx, m)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(script); err != nil {
		return err
	}
	if m.ID == "028" {
		if err := redactLegacyInvitations(tx); err != nil {
			return err
		}
	}
	if !applied {
		if _, err := tx.Exec(
			`INSERT INTO schema_version (id, author, description, applied_at, checksum) VALUES (?, ?, ?, ?, ?)`,
			m.ID, m.Author, m.Description, time.Now().Unix(), checksum(m),
		); err != nil {
			return fmt.Errorf("record version: %w", err)
		}
	}
	return tx.Commit()
}

// The old runner could mark an entire script complete after a duplicate
// column. Recover observable missing steps only. In particular, never repeat
// the one-off reset of placement acknowledgements in a recorded 011.
func needsLegacyRepair(tx *sql.Tx, id string) (bool, error) {
	var query string
	switch id {
	case "002":
		query = `SELECT EXISTS(SELECT 1 FROM pragma_table_info('chunks') WHERE name = 'created_at')
			AND (NOT EXISTS(SELECT 1 FROM pragma_table_info('chunks') WHERE name = 'ttl_seconds')
				OR NOT EXISTS(SELECT 1 FROM pragma_table_info('pending_chunks') WHERE name = 'ttl_seconds'))`
	case "010":
		query = `SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name = 'state_updated_at')
			AND NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = 'idx_messages_state_updated_at')`
	case "012":
		query = `SELECT count(*) IN (1, 2) FROM pragma_table_info('file_downloads')
			WHERE name IN ('cancelled_at', 'filename', 'total_chunks')`
	default:
		return false, nil
	}
	var missing bool
	err := tx.QueryRow(query).Scan(&missing)
	return missing, err
}

// Recognize the exact DDL forms in interrupted upgrades, leaving trigger
// bodies and backfills intact. New scripts execute as written.
var (
	legacyColumn = regexp.MustCompile(`(?m)^ALTER TABLE (\w+) ADD COLUMN (\w+) (\w+)( NOT NULL)?(?: DEFAULT (\w+|''))?;$`)
	legacyCreate = regexp.MustCompile(`(?m)^CREATE (TABLE|TRIGGER|INDEX|VIEW) (?:IF NOT EXISTS )?(\w+)\b`)
)

func resumeMigration(tx *sql.Tx, m Migration) (string, error) {
	script := m.SQLite
	switch m.ID {
	case "002", "006", "010", "011", "012":
		for _, match := range legacyColumn.FindAllStringSubmatch(script, -1) {
			var compatible bool
			err := tx.QueryRow(`SELECT upper(type) = ? AND "notnull" = ? AND pk = 0 AND hidden = 0
					AND coalesce(upper(dflt_value), '') = ?
				FROM pragma_table_xinfo(?) WHERE name = ? COLLATE NOCASE`,
				match[3], match[4] != "", match[5], match[1], match[2]).Scan(&compatible)
			if err == sql.ErrNoRows {
				if m.ID == "002" {
					// Before 002 these rows had no TTL at all. Apply the same
					// backfill as 023 instead of the historical column default.
					if match[2] == "ttl_seconds" {
						script += "\nUPDATE " + match[1] + " SET ttl_seconds = 31536000, created_at = CURRENT_TIMESTAMP;"
					}
					if match[2] == "created_at" {
						// SQLite refuses ADD COLUMN DEFAULT CURRENT_TIMESTAMP
						// on populated tables. Keep the original table and its
						// payloads in place. New writes always supply created_at.
						var populated bool
						if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM chunks)").Scan(&populated); err != nil {
							return "", err
						}
						if populated {
							script = strings.Replace(script, match[0],
								"ALTER TABLE chunks ADD COLUMN created_at DATETIME NOT NULL DEFAULT '1970-01-01 00:00:00';\nUPDATE chunks SET created_at = CURRENT_TIMESTAMP;", 1)
						}
					}
				}
				continue
			}
			if err != nil {
				return "", err
			}
			if !compatible {
				return "", fmt.Errorf("incompatible column %s.%s", match[1], match[2])
			}
			script = strings.Replace(script, match[0], "", 1)
		}
	case "015", "016", "017", "019", "020", "022":
		// SQLite stores the complete CREATE statement without IF NOT EXISTS
		// or its final delimiter. Reuse an existing object only on an exact
		// match, including constraints, trigger bodies and indexed columns.
		for _, match := range legacyCreate.FindAllStringSubmatch(script, -1) {
			var ddl string
			err := tx.QueryRow("SELECT sql FROM sqlite_schema WHERE name = ? COLLATE NOCASE", match[2]).Scan(&ddl)
			if err == sql.ErrNoRows {
				continue
			}
			if err != nil {
				return "", err
			}
			create := strings.Replace(ddl, "CREATE "+match[1]+" "+match[2], match[0], 1) + ";"
			if !strings.HasPrefix(create, match[0]) || !strings.Contains(script, create) {
				return "", fmt.Errorf("incompatible schema object %s", match[2])
			}
			script = strings.Replace(script, create, "", 1)
		}
	case "018":
		script = strings.Replace(script, "DROP TRIGGER ", "DROP TRIGGER IF EXISTS ", 1)
	}
	return script, nil
}
