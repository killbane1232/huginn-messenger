package store

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func peerNameTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	s, err := New(filepath.Join(t.TempDir(), "names.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestPeerNamesPersistIndependentlyOfPresenceAndReplicateOnRelogin(t *testing.T) {
	s := peerNameTestStore(t)
	for key, name := range map[string]string{"alice:key": "  Алиса 🐦  ", "alice:other-key": "Коллега"} {
		if err := s.SetPeerName(key, name); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := s.StorePeer("alice", "alice:key", "enc", "key", time.Now(), false); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := s.ExportReplicationSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.PeerNames) != 2 || snapshot.PeerNames[0].Name != "Алиса 🐦" {
		t.Fatalf("names: %+v", snapshot.PeerNames)
	}
	target := peerNameTestStore(t)
	if err := target.ImportReplicationSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	// An older client has no name field and must not erase private metadata.
	if err := target.ImportReplicationSnapshot(ReplicationSnapshot{Version: 1}); err != nil {
		t.Fatal(err)
	}
	var path string
	if err := target.db.QueryRow("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&path); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	names, err := reopened.GetPeerNames()
	if err != nil || !reflect.DeepEqual(names, snapshot.PeerNames) {
		t.Fatalf("restored names: %+v, %v", names, err)
	}
}

func TestPeerNameDeltaForwardsImportsAndResetWithoutResurrection(t *testing.T) {
	source, target, third := peerNameTestStore(t), peerNameTestStore(t), peerNameTestStore(t)
	if err := source.SetPeerName("alice:key", "Старое имя"); err != nil {
		t.Fatal(err)
	}
	old, err := source.ExportMessagesForStateSync(time.Time{}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	beforeImport := time.Now()
	if _, err := target.ImportStateSyncDelta(old); err != nil {
		t.Fatal(err)
	}
	forwarded, err := target.ExportMessagesForStateSync(beforeImport, time.Now())
	if err != nil || len(forwarded.PeerNames) != 1 {
		t.Fatalf("forwarded: %+v, %v", forwarded, err)
	}
	if _, err := third.ImportStateSyncDelta(forwarded); err != nil {
		t.Fatal(err)
	}
	beforeReset := time.Now()
	if err := source.SetPeerName("alice:key", "   "); err != nil {
		t.Fatal(err)
	}
	reset, err := source.ExportMessagesForStateSync(beforeReset, time.Now())
	if err != nil || len(reset.PeerNames) != 1 || reset.PeerNames[0].Name != "" {
		t.Fatalf("reset: %+v, %v", reset, err)
	}
	if _, err := target.ImportStateSyncDelta(reset); err != nil {
		t.Fatal(err)
	}
	if _, err := target.ImportStateSyncDelta(old); err != nil {
		t.Fatal(err)
	}
	beforeReplay := time.Now()
	if _, err := target.ImportStateSyncDelta(reset); err != nil {
		t.Fatal(err)
	}
	replayed, err := target.ExportMessagesForStateSync(beforeReplay, time.Now())
	if err != nil || len(replayed.PeerNames) != 0 {
		t.Fatalf("idempotent import requeued changes: %+v, %v", replayed, err)
	}
	names, _ := target.GetPeerNames()
	if len(names) != 1 || names[0].Name != "" {
		t.Fatalf("stale name resurrected: %+v", names)
	}
	// A stale relogin snapshot must obey the same merge rules.
	if err := target.ImportReplicationSnapshot(ReplicationSnapshot{Version: 1, PeerNames: old.PeerNames}); err != nil {
		t.Fatal(err)
	}
	names, _ = target.GetPeerNames()
	if names[0].Name != "" {
		t.Fatal("snapshot resurrected reset name")
	}
}

func TestPeerNameConcurrentEditsConvergeAndValidateAtomically(t *testing.T) {
	a, b := peerNameTestStore(t), peerNameTestStore(t)
	first := PeerName{PeerKey: "alice:key", Name: "A", UpdatedAt: time.Now().Add(time.Hour).UnixMicro()}
	second := first
	second.Name = "B"
	for _, name := range []PeerName{first, second} {
		if _, err := a.ImportStateSyncDelta(MessageReplicationDelta{PeerNames: []PeerName{name}}); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []PeerName{second, first} {
		if _, err := b.ImportStateSyncDelta(MessageReplicationDelta{PeerNames: []PeerName{name}}); err != nil {
			t.Fatal(err)
		}
	}
	an, _ := a.GetPeerNames()
	bn, _ := b.GetPeerNames()
	if !reflect.DeepEqual(an, bn) || an[0].Name != "B" {
		t.Fatalf("conflict diverged: %+v %+v", an, bn)
	}
	if err := a.SetPeerName("alice:key", "local edit"); err != nil {
		t.Fatal(err)
	}
	an, _ = a.GetPeerNames()
	if an[0].UpdatedAt <= second.UpdatedAt {
		t.Fatal("local edit must advance imported future revision")
	}
	for _, key := range []string{"", "alice", "alice:", ":key", "alice:key:extra"} {
		if a.SetPeerName(key, "name") == nil {
			t.Fatalf("accepted invalid key %q", key)
		}
	}
	if a.SetPeerName("alice:key", strings.Repeat("я", 129)) == nil {
		t.Fatal("accepted long name")
	}
	_, err := a.ImportStateSyncDelta(MessageReplicationDelta{PeerNames: []PeerName{
		{PeerKey: "bob:key", Name: "valid", UpdatedAt: 1}, {PeerKey: "invalid", Name: "bad", UpdatedAt: 1},
	}})
	if err == nil {
		t.Fatal("accepted invalid delta")
	}
	after, _ := a.GetPeerNames()
	if !reflect.DeepEqual(after, an) {
		t.Fatal("partially imported invalid delta")
	}
}
