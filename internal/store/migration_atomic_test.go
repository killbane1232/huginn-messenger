package store

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

func beforeMigration(t *testing.T, id string) (*sql.DB, string, Migration) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	migrationExec(t, db, schemaVersionTable())
	for _, m := range migrations {
		if m.ID == id {
			return db, path, m
		}
		if err := applyMigration(db, m); err != nil {
			t.Fatalf("setup migration %s: %v", m.ID, err)
		}
	}
	t.Fatalf("missing migration %s", id)
	return nil, "", Migration{}
}

func migrationExec(t *testing.T, db *sql.DB, script string, args ...any) {
	t.Helper()
	if _, err := db.Exec(script, args...); err != nil {
		t.Fatal(err)
	}
}

func migrationCount(t *testing.T, db *sql.DB, query string, want int) {
	t.Helper()
	var got int
	if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
		t.Fatalf("%s gave %d, want %d, error %v", query, got, want, err)
	}
}

func TestMigrationRollsBackDDLAndRetries(t *testing.T) {
	db, path, _ := beforeMigration(t, "016")
	// The trigger in the second step of 016 needs messages. Its failure
	// must undo the first step, which already created notification_inbox.
	migrationExec(t, db, "ALTER TABLE messages RENAME TO unavailable")
	if err := runMigrations(db); err == nil || !strings.Contains(err.Error(), "migration 016") {
		t.Fatalf("expected trigger creation failure: %v", err)
	}
	migrationCount(t, db, "SELECT count(*) FROM sqlite_schema WHERE name='notification_inbox'", 0)
	migrationCount(t, db, "SELECT count(*) FROM schema_version WHERE id='016'", 0)
	migrationExec(t, db, "ALTER TABLE unavailable RENAME TO messages")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	migrationCount(t, s.db, "SELECT count(*) FROM sqlite_schema WHERE name IN ('notification_inbox','remove_message_notification')", 2)
}

func TestMigrationRecoversLegacyPartialDownloadMetadata(t *testing.T) {
	for _, status := range []string{"unrecorded", "recorded"} {
		t.Run(status, func(t *testing.T) {
			db, path, m := beforeMigration(t, "012")
			// Old binaries could leave the first column behind, then write a
			// version marker on a duplicate before backfilling the other two.
			migrationExec(t, db, `INSERT INTO messages(message_uid,login,sender_login,chat_id,data,created_at)
				VALUES ('msg','a','a','a','{"files":[{"file_id":"f","filename":"old.txt","total_chunks":3}]}',100);
				INSERT INTO file_downloads(file_id, first_seen_at, expires_at) VALUES ('f',1,2);
				ALTER TABLE file_downloads ADD COLUMN cancelled_at INTEGER;
				UPDATE file_downloads SET cancelled_at=123;`)
			if status == "recorded" {
				migrationExec(t, db, "INSERT INTO schema_version(id,author,applied_at,checksum) VALUES (?,?,0,?)", m.ID, m.Author, checksum(m))
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				s, err := New(path)
				if err != nil {
					t.Fatal(err)
				}
				migrationCount(t, s.db, "SELECT count(*) FROM schema_version WHERE id='012'", 1)
				migrationCount(t, s.db, "SELECT count(*) FROM file_downloads WHERE cancelled_at=123 AND filename='old.txt' AND total_chunks=3", 1)
				migrationCount(t, s.db, "SELECT count(*) FROM attachment_refs WHERE file_id='f' AND filename='old.txt'", 1)
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestMigrationRejectsIncompatibleExistingColumn(t *testing.T) {
	db, _, _ := beforeMigration(t, "012")
	migrationExec(t, db, "ALTER TABLE file_downloads ADD COLUMN cancelled_at INTEGER NOT NULL DEFAULT 0")
	if err := runMigrations(db); err == nil || !strings.Contains(err.Error(), "file_downloads.cancelled_at") {
		t.Fatalf("incompatible definition was accepted: %v", err)
	}
	migrationCount(t, db, "SELECT count(*) FROM schema_version WHERE id='012'", 0)
}

func TestMigrationRepairsSkippedChunkAndStateSteps(t *testing.T) {
	db, _, _ := beforeMigration(t, "011")
	// Reproduce a version marker after a duplicate first column in each
	// script. Keep the existing rows to check the missing defaults/backfill.
	migrationExec(t, db, `ALTER TABLE chunks DROP COLUMN ttl_seconds;
		ALTER TABLE pending_chunks DROP COLUMN ttl_seconds;
		INSERT INTO chunks(file_id,chunk_index,data) VALUES ('f',0,x'01');
		DROP INDEX idx_messages_state_updated_at;
		INSERT INTO messages(message_uid,login,sender_login,chat_id,data,created_at)
			VALUES ('msg','a','a','a','{}',123);`)
	if err := runMigrations(db); err != nil {
		t.Fatal(err)
	}
	migrationCount(t, db, "SELECT count(*) FROM chunks WHERE file_id='f' AND ttl_seconds=31536000 AND data=x'01'", 1)
	migrationCount(t, db, "SELECT count(*) FROM pragma_table_info('pending_chunks') WHERE name='ttl_seconds'", 1)
	migrationCount(t, db, "SELECT count(*) FROM messages WHERE message_uid='msg' AND state_updated_at=123", 1)
	migrationCount(t, db, "SELECT count(*) FROM sqlite_schema WHERE name='idx_messages_state_updated_at'", 1)
}

func TestMigrationRejectsIncompatibleAttachmentSchema(t *testing.T) {
	db, _, _ := beforeMigration(t, "022")
	migrationExec(t, db, "CREATE TABLE download_details (file_id TEXT PRIMARY KEY)")
	if err := runMigrations(db); err == nil || !strings.Contains(err.Error(), "download_details") {
		t.Fatalf("incompatible table was accepted: %v", err)
	}
	migrationCount(t, db, "SELECT count(*) FROM schema_version WHERE id='022'", 0)
}

func TestMigrationResumesExistingLegacyObjects(t *testing.T) {
	for _, id := range []string{"002", "006", "010", "011", "012", "015", "016", "017", "018", "019", "020", "022"} {
		t.Run(id, func(t *testing.T) {
			db, _, m := beforeMigration(t, id)
			// The process stopped after the DDL but before recording a version.
			migrationExec(t, db, m.SQLite)
			if err := runMigrations(db); err != nil {
				t.Fatalf("legacy migration %s: %v", id, err)
			}
			migrationCount(t, db, "SELECT count(*) FROM schema_version", len(migrations))
		})
	}
}

func TestMigrationAttachmentIndexVersionFailureAndRestart(t *testing.T) {
	db, path, _ := beforeMigration(t, "022")
	migrationExec(t, db, `INSERT INTO messages(message_uid,login,sender_login,chat_id,data,created_at)
		VALUES ('msg','a','a','a','{"files":[{"file_id":"f"}],"send_error":"offline"}',100);
		INSERT INTO notification_inbox(message_uid) VALUES('msg');
		CREATE TRIGGER simulate_interrupt BEFORE INSERT ON schema_version WHEN NEW.id='022'
		BEGIN SELECT RAISE(ABORT, 'interrupted'); END;`)
	if err := runMigrations(db); err == nil || !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("expected a failed version insert: %v", err)
	}
	migrationCount(t, db, "SELECT count(*) FROM schema_version WHERE id='022'", 0)
	migrationCount(t, db, "SELECT count(*) FROM sqlite_schema WHERE name IN ('attachment_refs','attachment_insert','message_attachments','download_details')", 0)
	migrationCount(t, db, "SELECT count(*) FROM notification_inbox WHERE message_uid='msg'", 1)
	migrationExec(t, db, "DROP TRIGGER simulate_interrupt")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	migrationCount(t, s.db, "SELECT count(*) FROM schema_version WHERE id='022'", 1)
	migrationCount(t, s.db, "SELECT count(*) FROM attachment_refs WHERE file_id='f'", 1)
	migrationCount(t, s.db, "SELECT count(*) FROM notification_inbox WHERE message_uid='msg'", 0)
}
