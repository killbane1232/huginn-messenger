package store

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/killbane1232/huginn-messenger/internal/config"
)

func TestUpgradeRemovesObsoleteRelaySettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "huginn.db")
	st, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"muninn_ice", "turn_addr", "turn_user", "turn_pass", "username"} {
		if err := st.SetConfigValue(key, "legacy"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.db.Exec(`DELETE FROM schema_version WHERE id IN ('013','021')`); err != nil {
		t.Fatal(err)
	}
	st.Close()
	st, err = New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, key := range []string{"muninn_ice", "turn_addr", "turn_user", "turn_pass"} {
		if _, err := st.GetConfigValue(key); !errors.Is(err, ErrConfigNotFound) {
			t.Fatalf("legacy key %s remains: %v", key, err)
		}
	}
	if username, err := st.GetConfigValue("username"); err != nil || username != "legacy" {
		t.Fatalf("unrelated setting changed: %q, %v", username, err)
	}
	var cfg config.Config
	if err := json.Unmarshal([]byte(`{"muninn_ice":{},"muninn":"https://server.example","turn_addr":"legacy","turn_user":"legacy","turn_pass":"legacy"}`), &cfg); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveAppConfig(&cfg); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"muninn_ice", "turn_addr", "turn_user", "turn_pass"} {
		if _, err := st.GetConfigValue(key); !errors.Is(err, ErrConfigNotFound) {
			t.Fatalf("legacy import restored %s: %v", key, err)
		}
	}
}
