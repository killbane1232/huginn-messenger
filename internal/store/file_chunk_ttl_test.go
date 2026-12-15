package store

import (
	"path/filepath"
	"testing"
	"time"
)

func TestUpgradeMissingChunkTTLs(t *testing.T) {
	db, path, _ := beforeMigration(t, "023")
	old := time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC)
	// Simulate an older database which predated NOT NULL constraints as well.
	for _, table := range []string{"chunks", "pending_chunks", "failed_chunks"} {
		migrationExec(t, db, "ALTER TABLE "+table+" DROP COLUMN ttl_seconds")
		migrationExec(t, db, "ALTER TABLE "+table+" ADD COLUMN ttl_seconds INTEGER")
	}
	for idx, ttl := range []any{nil, 0, -1, 1234} {
		migrationExec(t, db, `INSERT INTO chunks (file_id,chunk_index,data,created_at,ttl_seconds) VALUES('f',?,x'AA',?,?)`, idx, old, ttl)
		migrationExec(t, db, `INSERT INTO pending_chunks(file_id,chunk_index,recipient_id,sender_id,data,hash,signature,created_at,placed,persist,ttl_seconds) VALUES('f',?,'','alice',x'BB','hash','sig',?,1,1,?)`, idx, old, ttl)
		migrationExec(t, db, `INSERT INTO failed_chunks (file_id,chunk_index,recipient_id,created_at,ttl_seconds) VALUES('m',?,'bob',?,?)`, idx, old.Unix(), ttl)
	}
	// A failure in a later statement must roll back earlier changes as well.
	migrationExec(t, db, `CREATE TRIGGER reject_update BEFORE UPDATE ON failed_chunks BEGIN SELECT RAISE(ABORT,'fixture'); END`)
	if err := runMigrations(db); err == nil {
		t.Fatal("failed upgrade reported success")
	}
	migrationCount(t, db, "SELECT count(*) FROM schema_version WHERE id='023'", 0)
	migrationCount(t, db, "SELECT count(*) FROM chunks WHERE coalesce(ttl_seconds,0)<=0", 3)
	migrationCount(t, db, "SELECT count(*) FROM pending_chunks WHERE coalesce(ttl_seconds,0)<=0", 3)
	migrationExec(t, db, "DROP TRIGGER reject_update")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before := time.Now().UTC().Truncate(time.Second)
	st, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	after := time.Now().UTC()
	for _, table := range []string{"chunks", "pending_chunks", "failed_chunks"} {
		migrationCount(t, st.db, "SELECT count(*) FROM "+table, 4)
		migrationCount(t, st.db, "SELECT count(*) FROM "+table+" WHERE ttl_seconds=31536000", 3)
		migrationCount(t, st.db, "SELECT count(*) FROM "+table+" WHERE chunk_index=3 AND ttl_seconds=1234", 1)
	}
	migrationCount(t, st.db, "SELECT count(*) FROM chunks WHERE data=x'AA'", 4)
	migrationCount(t, st.db, "SELECT count(*) FROM pending_chunks WHERE data=x'BB' AND placed=1 AND persist=1 AND signature='sig'", 4)
	var start time.Time
	for _, table := range []string{"chunks", "pending_chunks"} {
		var kept time.Time
		if err := st.db.QueryRow("SELECT created_at FROM " + table + " WHERE chunk_index=3").Scan(&kept); err != nil || !kept.Equal(old) {
			t.Fatalf("positive lease start changed in %s: %v %v", table, kept, err)
		}
		if err := st.db.QueryRow("SELECT created_at FROM " + table + " WHERE chunk_index=0").Scan(&start); err != nil || start.Before(before) || start.After(after) {
			t.Fatalf("incorrect lease start in %s: %v %v", table, start, err)
		}
	}
	var failedStart int64
	if err := st.db.QueryRow("SELECT created_at FROM failed_chunks WHERE chunk_index=0").Scan(&failedStart); err != nil || failedStart < before.Unix() || failedStart > after.Unix() {
		t.Fatalf("incorrect failed chunk start: %d %v", failedStart, err)
	}
	if data, ttl, err := st.GetChunkWithTTL("f", 1); err != nil || len(data) != 1 || ttl > 31536000 || ttl < 31535940 {
		t.Fatalf("migrated chunk immediately inaccessible: %d %v", ttl, err)
	}
	// Moving the start back lets the test detect a second migration even if
	// both opens happen in the same second.
	migrationExec(t, st.db, "UPDATE chunks SET created_at=? WHERE chunk_index=2", old)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var kept time.Time
	if err := reopened.db.QueryRow("SELECT created_at FROM chunks WHERE chunk_index=2").Scan(&kept); err != nil || !kept.Equal(old) {
		t.Fatal("reopening extended an existing lease", err)
	}
	migrationCount(t, reopened.db, "SELECT count(*) FROM schema_version WHERE id='023'", 1)
}

func TestChunkUpgradeFromBeforeTTLColumns(t *testing.T) {
	db, _, _ := beforeMigration(t, "002")
	migrationExec(t, db, "INSERT INTO chunks(file_id,chunk_index,data) VALUES ('old',0,x'01')")
	migrationExec(t, db, `INSERT INTO pending_chunks(file_id,chunk_index,recipient_id,sender_id,data,hash,signature,created_at) VALUES('old',0,'','alice',x'01','hash','sig','2019-01-01 00:00:00')`)
	if err := runMigrations(db); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"chunks", "pending_chunks"} {
		migrationCount(t, db, "SELECT count(*) FROM "+table+" WHERE file_id='old' AND data=x'01' AND ttl_seconds=31536000 AND created_at>=datetime('now','-1 minute')", 1)
	}
}

func TestChunkLeaseExpirationAndOutboxFallback(t *testing.T) {
	st, err := New(filepath.Join(t.TempDir(), "chunks.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	start := time.Now().UTC().Truncate(time.Second)
	end := start.Add(365 * 24 * time.Hour)
	if FileChunkTTLSeconds != 31536000 || RemainingChunkTTL(start, FileChunkTTLSeconds, end.Add(-time.Nanosecond)) != 1 || RemainingChunkTTL(start, FileChunkTTLSeconds, end) != 0 {
		t.Fatal("incorrect year boundary")
	}
	if err := st.StoreChunk("cache", 0, []byte("file"), 0); err != nil {
		t.Fatal(err)
	}
	if err := st.StorePendingChunk(&PendingChunk{FileID: "cache", ChunkIndex: 0, CreatedAt: start, Data: []byte("file"), Persist: true}); err != nil {
		t.Fatal(err)
	}
	migrationExec(t, st.db, "UPDATE chunks SET created_at=? WHERE file_id='cache'", start)
	for _, table := range []string{"chunks", "pending_chunks"} {
		migrationCount(t, st.db, "SELECT count(*) FROM "+table+" WHERE ttl_seconds=31536000", 1)
	}
	for _, cleanup := range []func(time.Time) error{st.DeleteExpiredChunks, st.DeleteExpiredPendingChunks} {
		if err = cleanup(end.Add(-time.Nanosecond)); err != nil {
			t.Fatal(err)
		}
	}
	if data, _, err := st.GetChunkWithTTL("cache", 0); err != nil || string(data) != "file" {
		t.Fatal("chunk removed before deadline", err)
	}
	if err = st.DeleteExpiredChunks(end); err != nil {
		t.Fatal(err)
	}
	migrationCount(t, st.db, "SELECT count(*) FROM chunks", 0)
	if data, ttl, err := st.GetChunkWithTTL("cache", 0); err != nil || string(data) != "file" || ttl < 31535940 {
		t.Fatal("live outbox copy unavailable", err)
	}
	if err = st.DeleteExpiredPendingChunks(end); err != nil {
		t.Fatal(err)
	}
	migrationCount(t, st.db, "SELECT count(*) FROM pending_chunks", 0)
	// The periodic cleaner has not run yet. Expired bytes must still be inaccessible.
	if err = st.StoreChunk("expired", 0, []byte("old"), 60); err != nil {
		t.Fatal(err)
	}
	migrationExec(t, st.db, "UPDATE chunks SET created_at=? WHERE file_id='expired'", start.Add(-time.Hour))
	if data, err := st.GetChunk("expired", 0); err != nil || data != nil {
		t.Fatal("served expired data", err)
	}
	if parts, err := st.ListChunks("expired"); err != nil || len(parts) > 0 {
		t.Fatal("assembled expired data", err)
	}
}

func TestDuplicateChunksDoNotRenewOrHideOutbox(t *testing.T) {
	st, err := New(filepath.Join(t.TempDir(), "copy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err = st.StoreChunk("id", 0, []byte("file"), 60); err != nil {
		t.Fatal(err)
	}
	for _, ttl := range []int{0, 31536000} {
		if err = st.StoreChunk("id", 0, []byte("file"), ttl); err != nil {
			t.Fatal(err)
		}
	}
	migrationCount(t, st.db, "SELECT count(*) FROM chunks WHERE file_id='id' AND ttl_seconds=60", 1)
	migrationExec(t, st.db, "UPDATE chunks SET created_at=? WHERE file_id='id'", time.Now().UTC().Add(-time.Hour))
	if err = st.StorePendingChunk(&PendingChunk{FileID: "id", Data: []byte("active"), CreatedAt: time.Now().UTC(), Persist: true, TTLSeconds: 120}); err != nil {
		t.Fatal(err)
	}
	if data, ttl, err := st.GetChunkWithTTL("id", 0); err != nil || string(data) != "active" || ttl <= 0 || ttl > 120 {
		t.Fatalf("expired cache masked live outbox data: ttl=%d %v", ttl, err)
	}
	if err = st.StoreChunk("id", 0, []byte("file"), 80); err != nil {
		t.Fatal(err)
	}
	if data, ttl, err := st.GetChunkWithTTL("id", 0); err != nil || string(data) != "file" || ttl <= 0 || ttl > 80 {
		t.Fatalf("expired copy was not replaced: ttl=%d %v", ttl, err)
	}
}
