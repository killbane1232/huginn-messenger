package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRecreatedFrontendReclaimsOnlyItsRNSCore(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, "rns", "config")
	if err := os.MkdirAll(filepath.Dir(configPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, []byte("[reticulum]\n share_instance = No\n enable_transport = No\n[interfaces]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(root, "huginn.db")
	const destination = "rns://0123456789abcdef0123456789abcdef"
	old := createMessenger("original", destination, dbPath, "1m", "", nil, configPath)
	if old <= 0 {
		t.Fatalf("initial core: %d", old)
	}
	defer messenger_destroy(old)
	identity := getInstance(int64(old)).m.ID

	// A path typo must not displace a working instance or alter its saved settings.
	missing := filepath.Join(root, "typo", "config")
	if rejected := createMessengerOwned(true, "replacement", destination, dbPath, "1w", "", nil, missing); rejected > 0 {
		messenger_destroy(rejected)
		t.Fatal("accepted a missing RNS configuration")
	}
	running := getInstance(int64(old))
	if running == nil {
		t.Fatal("typo stopped working core")
	}
	edit := running.m.Config()
	edit.RNSConfig = missing
	if err := running.m.SaveConfig(edit); err == nil || running.m.Config().RNSConfig != configPath {
		t.Fatal("invalid setting replaced working path", err)
	}
	if _, err := os.Stat(filepath.Dir(missing)); !os.IsNotExist(err) {
		t.Fatal("created typo directory")
	}

	// Simulate a fresh Dart isolate: its handle is zero while Go still owns RNS.
	// Ordinary creation cannot start a second Reticulum instance in this process.
	if duplicate := createMessenger("replacement", destination, dbPath, "1w", "", nil, configPath); duplicate > 0 {
		messenger_destroy(duplicate)
		t.Fatal("created two concurrent RNS cores")
	}
	// A request for another database must not take over this account.
	if other := createMessengerOwned(true, "other", destination, filepath.Join(root, "other.db"), "1w", "", nil, configPath); other > 0 {
		messenger_destroy(other)
		t.Fatal("another database displaced the running RNS core")
	}
	if getInstance(int64(old)) == nil {
		t.Fatal("another database lost the original core")
	}

	replacement := createMessengerOwned(true, "replacement", destination, dbPath, "1w", "", nil, configPath)
	if replacement <= 0 {
		t.Fatalf("could not recover orphaned RNS core: %d", replacement)
	}
	defer messenger_destroy(replacement)
	if getInstance(int64(old)) != nil {
		t.Fatal("old handle still owns a core")
	}
	current := getInstance(int64(replacement))
	if current.m.Config().ChunkTTL != "1m" {
		t.Fatal("frontend default overwrote the saved attachment TTL")
	}
	if current.m.ID != identity || current.cfg.Username != "original" {
		t.Fatalf("account changed on recovery: %s %s", current.m.ID, current.cfg.Username)
	}
	// Disposal from the retired frontend must not stop the replacement or panic.
	messenger_destroy(old)
	messenger_destroy(old)
	if getInstance(int64(replacement)) != current {
		t.Fatal("stale disposal destroyed the replacement")
	}
}
