package messenger

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/killbane1232/huginn-messenger/internal/config"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestExplicitAndSavedConfigCannotSilentlyIsolate(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "core.db")
	const addr = "rns://0123456789abcdef0123456789abcdef"
	path := filepath.Join(dir, "typo", "config")
	check := func(opts ...MessengerOption) {
		t.Helper()
		m, err := New("test", muninn.NewClient(addr), db, opts...)
		if m != nil {
			m.Shutdown()
		}
		if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), path) {
			t.Fatalf("missing file %q: %v", path, err)
		}
		if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
			t.Fatal("created missing RNS state", err)
		}
	}
	check(WithRNSConfig(path))
	if _, err := os.Stat(db); !os.IsNotExist(err) {
		t.Fatal("opened new database for missing config")
	}
	st, err := store.New(db)
	if err != nil {
		t.Fatal(err)
	}
	saved := &config.Config{Username: "test", MuninnAddr: addr, RNSConfig: path}
	if err = st.SaveAppConfig(saved); err != nil {
		t.Fatal(err)
	}
	if err = st.Close(); err != nil {
		t.Fatal(err)
	}
	check()
	path = db + ".rns/config"
	st, err = store.New(db)
	if err != nil {
		t.Fatal(err)
	}
	saved.RNSConfig = path
	if err = st.SaveAppConfig(saved); err != nil {
		t.Fatal(err)
	}
	if err = st.Close(); err != nil {
		t.Fatal(err)
	}
	check()
}
