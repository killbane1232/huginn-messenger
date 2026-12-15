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
			if err = s.SaveKeysJSON("original"); err != nil {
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
			if err = s.ImportProfile(snapshot, "next", after); err == nil {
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
			if keys, e := s.GetKeysJSON(); e != nil || keys != "original" {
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
			if err = s.ImportProfile(snapshot, "next", after); err != nil {
				t.Fatal(err)
			}
			if found, e := s.FindMessageById("new"); e != nil || !found {
				t.Fatal("missing new message", e)
			}
			if keys, e := s.GetKeysJSON(); e != nil || keys != "next" {
				t.Fatal("missing new keys", e)
			}
			if got, e := s.LoadAppConfig(); e != nil || !reflect.DeepEqual(got, after) {
				t.Fatalf("config after retry: %+v %v", got, e)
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
