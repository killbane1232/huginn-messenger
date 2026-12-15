package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestAttachmentIndexBackfillsExistingDatabase(t *testing.T) {
	// Build the actual pre-index schema. No current message triggers get a
	// chance to populate the index before the first post-upgrade startup.
	path := filepath.Join(t.TempDir(), "legacy.db")
	legacy, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if _, err := legacy.Exec(schemaVersionTable()); err != nil {
		t.Fatal(err)
	}
	for _, m := range migrations {
		if m.ID >= "022" {
			break
		}
		if _, err := legacy.Exec(m.SQLite); err != nil {
			t.Fatalf("legacy migration %s: %v", m.ID, err)
		}
		if _, err := legacy.Exec("INSERT INTO schema_version(id,author,applied_at,checksum) VALUES (?,?,0,?)", m.ID, m.Author, checksum(m)); err != nil {
			t.Fatal(err)
		}
	}
	const mixed = `{"files":[{"file_id":"first","filename":"old.txt","total_chunks":3},{"file_id":"second","total_chunks":1},{"file_id":"done","total_chunks":2}]}`
	for id, data := range map[string]string{
		"incoming":  mixed,
		"overlap":   `{"files":[{"file_id":"day","file_hash":"hash-day","total_chunks":3},{"file_id":"night","file_hash":"hash-night","total_chunks":2}]}`,
		"original":  `{"files":[{"file_id":"source","file_path":"/original.txt","total_chunks":3}]}`,
		"cancelled": `{"files":[{"file_id":"cancel","total_chunks":1}]}`,
		"stopped":   `{"files":[{"file_id":"stop","total_chunks":1}]}`,
		"empty":     `{"files":[{"file_id":"empty"},{"filename":"no-id"}]}`,
		"failure":   `{"send_error":"offline"}`,
		"bad":       "not json",
	} {
		if _, err := legacy.Exec(`INSERT INTO messages(message_uid,login,sender_login,chat_id,data,created_at)
			VALUES (?, 'sender:key','sender','sender:key',?,100)`, id, []byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := legacy.Exec(`
		INSERT INTO file_downloads(file_id, first_seen_at, expires_at, completed_at, stopped_at, cancelled_at, local_path)
		VALUES ('first',10,4102444800,NULL,NULL,NULL,''),
 ('day',10,20,15,NULL,NULL,'/same.txt'),
 ('night',10,20,16,NULL,NULL,'/same.txt'),
		       ('done',10,20,15,NULL,NULL,'/legacy.txt'),
		       ('cancel',10,20,NULL,14,14,''),
		       ('stop',10,20,NULL,14,NULL,'');
		INSERT INTO notification_inbox(message_uid) VALUES ('incoming'),('failure');`); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}

	for pass := range 2 {
		db, err := New(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		rows, err := db.IncompleteAttachments("", 64)
		if err != nil || len(rows) != 1 || rows[0].MessageUID != "incoming" || rows[0].Login != "sender:key" || string(rows[0].Data) != mixed {
			t.Fatalf("open %d, expected a single distinct resumable message: %+v, %v", pass, rows, err)
		}
		if state, err := db.GetFileDownload("done"); err != nil || state.LocalPath != "/legacy.txt" || state.Fingerprint != "" || state.CompletedAt == nil {
			t.Fatalf("pre-existing download lost its path or acquired a deletion receipt: %+v, %v", state, err)
		}
		for _, id := range []string{"day", "night"} {
			if state, err := db.GetFileDownload(id); err != nil || state.LocalPath != "/same.txt" || state.Digest != "hash-"+id || state.Fingerprint != "" {
				t.Fatalf("unverified legacy collision: %+v %v", state, err)
			}
		}
		if _, err := db.AttachmentMessage("source"); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("outgoing original considered downloadable: %v", err)
		}
		if row, err := db.AttachmentMessage("second"); err != nil || row.MessageUID != "incoming" {
			t.Fatalf("untracked attachment missing: %+v, %v", row, err)
		}
		var notices string
		if err := db.db.QueryRow("SELECT group_concat(message_uid) FROM notification_inbox").Scan(&notices); err != nil || notices != "incoming" {
			t.Fatalf("migrated notifications %q: %v", notices, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAttachmentIndexFollowsMessageChanges(t *testing.T) {
	db, err := New(filepath.Join(t.TempDir(), "changes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.SaveMessage("m", "sender:key", "sender", "sender:key", []byte(`{"files":[{"file_id":"first","total_chunks":1}]}`), time.Now()); err != nil {
		t.Fatal(err)
	}
	check := func(id string, want bool) {
		t.Helper()
		got, err := db.AttachmentMessage(id)
		if want && (err != nil || got.MessageUID != "m") || !want && !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("expected attachment %q present=%v, got %+v, %v", id, want, got, err)
		}
	}
	check("first", true)
	if _, err := db.db.Exec("UPDATE messages SET data=? WHERE message_uid='m'", []byte(`{"files":[{"file_id":"next","total_chunks":1}]}`)); err != nil {
		t.Fatal(err)
	}
	check("first", false)
	check("next", true)
	if _, err := db.db.Exec("DELETE FROM messages WHERE message_uid='m'"); err != nil {
		t.Fatal(err)
	}
	check("next", false)
}

// Interleave completed rows with the active ones to exercise skipping at the
// beginning, between pages and at the end of the ordered message IDs.
func indexedAttachmentHistory(t testing.TB, completed, active int) *SQLiteStore {
	t.Helper()
	db, err := New(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	tx, err := db.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < ?)
		INSERT INTO messages(message_uid,login,sender_login,chat_id,data,created_at)
		SELECT printf('m%06d',n),'peer:key','peer','peer:key',
		       CAST(json_object('text', printf('%0800d',n), 'files',
		       json_array(json_object('file_id', printf('f%06d',n), 'filename','file.txt','total_chunks',2))) AS BLOB),n
		FROM seq`, completed+active); err != nil {
		t.Fatal(err)
	}
	gap := completed/active + 1
	if _, err := tx.Exec(`WITH files AS (
			SELECT file_id, CAST(substr(file_id,2) AS INTEGER) % ? != ? AS done FROM attachment_refs
		)
		INSERT INTO file_downloads(file_id,first_seen_at,expires_at,completed_at,local_path)
		SELECT file_id,1,4102444800,CASE WHEN done THEN 2 END,
		       CASE WHEN done THEN '/downloads/' || file_id ELSE '' END
		FROM files`, gap, gap/2); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestIncompleteAttachmentsPagesSkipCompletedHistory(t *testing.T) {
	const completed, active = 5000, 5
	db := indexedAttachmentHistory(t, completed, active)
	after := ""
	for page, want := range []int{2, 2, 1, 0} {
		rows, err := db.IncompleteAttachments(after, 2)
		if err != nil || len(rows) != want {
			t.Fatalf("page %d: expected %d rows, got %d: %v", page, want, len(rows), err)
		}
		for i, r := range rows {
			gap := completed/active + 1
			n := (page*2+i)*gap + gap/2
			if r.MessageUID != fmt.Sprintf("m%06d", n) || r.Login != "peer:key" || !json.Valid(r.Data) {
				t.Fatalf("unexpected attachment on page %d: %s", page, r.MessageUID)
			}
			after = r.MessageUID
		}
	}
}

// Compare only the database work formerly required to start a resume pass.
// The benchmark excludes file hashing, decryption, network and fixture setup.
func BenchmarkAttachmentResume(b *testing.B) {
	const completed, active = 5000, 5
	db := indexedAttachmentHistory(b, completed, active)
	b.Run("incomplete", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rows, err := db.IncompleteAttachments("", 64)
			if err != nil || len(rows) != active {
				b.Fatalf("expected %d messages, got %d: %v", active, len(rows), err)
			}
		}
	})
	b.Run("replication-snapshot", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			snapshot, err := db.ExportReplicationSnapshot()
			if err != nil || len(snapshot.Messages) != completed+active {
				b.Fatalf("expected %d messages, got %d: %v", completed+active, len(snapshot.Messages), err)
			}
		}
	})
}
