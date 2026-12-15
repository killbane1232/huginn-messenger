package store

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/config"
)

func TestProfileAndDirectoryRollbackAfterReopen(t *testing.T) {
	const originalKeys = `{"sign_public":"original"}`
	const nextKeys = `{"sign_public":"updated"}`
	for _, field := range []string{ConfigCryptoKeys, ConfigUsername, ConfigMuninnServers, ConfigPeerFlag} {
		t.Run(field, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.db")
			s, err := New(path)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			before := &config.Config{Username: "alice", PeerID: "local", RNSConfig: "old", MuninnAddr: "primary", MuninnServers: []string{"backup"}, ChunkTTL: "1d", PeerFlag: "thin"}
			after := &config.Config{Username: "bob", PeerID: "local", RNSConfig: "updated", MuninnAddr: "next", MuninnServers: []string{"new-backup"}, ChunkTTL: "1m", PeerFlag: "thick"}
			if err = s.SaveAppConfig(before); err != nil {
				t.Fatal(err)
			}
			if err = s.SaveKeysJSON(originalKeys); err != nil {
				t.Fatal(err)
			}
			if err = s.SaveMessage("old", "a", "a", "a", []byte(`{"msg_id":"old"}`), time.Now()); err != nil {
				t.Fatal(err)
			}
			snapshot := ReplicationSnapshot{Version: 1, Messages: []ReplicatedMessage{{MessageUID: "new", Login: "b", SenderLogin: "b", ChatID: "b", Data: []byte(`{"msg_id":"new"}`), CreatedAt: time.Now().UnixMicro()}}}
			if _, err = s.db.Exec(fmt.Sprintf(`CREATE TRIGGER stop_write BEFORE UPDATE ON config_values WHEN NEW.name='%s' BEGIN SELECT RAISE(ABORT,'write failed'); END`, field)); err != nil {
				t.Fatal(err)
			}
			if field != ConfigCryptoKeys && s.SaveAppConfig(after) == nil {
				t.Fatal("configuration write unexpectedly succeeded")
			}
			if err = s.ImportProfile(snapshot, nextKeys, after); err == nil {
				t.Fatal("profile import unexpectedly succeeded")
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = New(path)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if got, e := s.LoadAppConfig(); e != nil || !reflect.DeepEqual(got, before) {
				t.Fatalf("partial config after reopen: %+v %v", got, e)
			}
			if keys, e := s.GetKeysJSON(); e != nil || keys != originalKeys {
				t.Fatal("partial key change", e)
			}
			if found, e := s.FindMessageById("new"); e != nil || found {
				t.Fatal("partially imported message", e)
			}
			if found, e := s.FindMessageById("old"); e != nil || !found {
				t.Fatal("missing old message", e)
			}
			if _, err = s.db.Exec("DROP TRIGGER stop_write"); err != nil {
				t.Fatal(err)
			}
			if err = s.ImportProfile(snapshot, nextKeys, after); err != nil {
				t.Fatal(err)
			}
			if found, e := s.FindMessageById("new"); e != nil || !found {
				t.Fatal("missing new message", e)
			}
			if found, e := s.FindMessageById("old"); e != nil || found {
				t.Fatal("old profile visible", e)
			}
			if keys, e := s.GetKeysJSON(); e != nil || keys != nextKeys {
				t.Fatal("missing new keys", e)
			}
			if got, e := s.LoadAppConfig(); e != nil || !reflect.DeepEqual(got, after) {
				t.Fatalf("config after retry: %+v %v", got, e)
			}
			if err = s.ImportProfile(ReplicationSnapshot{}, originalKeys, before); err != nil {
				t.Fatal(err)
			}
			if found, e := s.FindMessageById("old"); e != nil || !found {
				t.Fatal("previous profile lost", e)
			}
			if found, e := s.FindMessageById("new"); e != nil || found {
				t.Fatal("new profile visible after switching back", e)
			}
			if inbox, e := s.PendingNotifications(64); e != nil || len(inbox) != 1 {
				t.Fatal("notification inbox not restored", e)
			}

		})
	}
}

func TestLoadAppConfigDistinguishesReadFailure(t *testing.T) {
	s, err := New(filepath.Join(t.TempDir(), "app.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.LoadAppConfig(); !errors.Is(err, ErrConfigNotFound) {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.LoadAppConfig(); err == nil || errors.Is(err, ErrConfigNotFound) {
		t.Fatalf("masked read failure: %v", err)
	}
}

func TestInactiveProfilePayloadsExpireWithoutCrossingAccounts(t *testing.T) {
	s, err := New(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a, b := `{"sign_public":"a"}`, `{"sign_public":"b"}`
	if err := s.SaveKeysJSON(a); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{PeerID: "local", Username: "test"}
	for _, id := range []string{"expired", "kept"} {
		ttl := 31536000
		if id == "expired" {
			ttl = 1
		}
		if err := s.StoreChunk(id, 0, []byte("profile A"), ttl); err != nil {
			t.Fatal(err)
		}
		if err := s.StorePendingChunk(&PendingChunk{FileID: id, Data: []byte("profile A"), TTLSeconds: ttl, CreatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ImportProfile(ReplicationSnapshot{}, b, cfg); err != nil {
		t.Fatal(err)
	}
	if data, err := s.GetChunk("kept", 0); err != nil || data != nil {
		t.Fatal("cross-account chunk", err)
	}
	if err := s.StoreChunk("expired", 0, []byte("profile B"), 31536000); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Hour)
	if err := s.DeleteExpiredChunks(now); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteExpiredPendingChunks(now); err != nil {
		t.Fatal(err)
	}
	if data, err := s.GetChunk("expired", 0); err != nil || string(data) != "profile B" {
		t.Fatal("wrong chunk removed", err)
	}
	if err := s.ImportProfile(ReplicationSnapshot{}, a, cfg); err != nil {
		t.Fatal(err)
	}
	if data, err := s.GetChunk("expired", 0); err != nil || data != nil {
		t.Fatal("inactive chunk did not expire", err)
	}
	if data, err := s.GetChunk("kept", 0); err != nil || string(data) != "profile A" {
		t.Fatal("live chunk lost", err)
	}
}
