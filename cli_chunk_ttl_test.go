package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/killbane1232/huginn-messenger/internal/config"
	"github.com/killbane1232/huginn-messenger/internal/messenger"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestCLIChunkTTLPrecedence(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("MUNINN_ADDR", "rns://0123456789abcdef0123456789abcdef")
	t.Setenv("MUNINN_SERVERS", "")
	previous, args := flag.CommandLine, os.Args
	t.Cleanup(func() { flag.CommandLine, os.Args = previous, args })

	open := func(db string, flags ...string) *messenger.Messenger {
		t.Helper()
		os.Args = append([]string{"huginn", "--stdio", "--db", db, "--username", "fixture"}, flags...)
		flag.CommandLine = flag.NewFlagSet("huginn", flag.ContinueOnError)
		cfg := config.Parse()
		opts := append(cliOptions(cfg), messenger.WithRNSNetwork(rnstest.NewEndpoint(db)))
		m, err := messenger.New(cfg.Username, muninn.NewClient(cfg.MuninnAddr), cfg.DBPath, opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(m.Shutdown)
		return m
	}

	// A file setting in the CLI working directory also seeds a new DB elsewhere.
	db := filepath.Join(dir, "data", "fixture.db")
	if err := os.MkdirAll(filepath.Dir(db), 0700); err != nil {
		t.Fatal(err)
	}
	m := open(db)
	if m.Config().ChunkTTL != "1w" {
		t.Fatal("missing default TTL")
	}
	m.Shutdown()
	if err := os.WriteFile("config.conf", []byte(`{"chunk_ttl":"1m"}`), 0600); err != nil {
		t.Fatal(err)
	}
	m = open(filepath.Join(dir, "data", "from-file.db"))
	if m.Config().ChunkTTL != "1m" {
		t.Fatal("config file TTL not loaded")
	}
	m.Shutdown()

	m = open(db, "--chunk-ttl", "1d")
	if m.Config().ChunkTTL != "1d" {
		t.Fatal("flag did not override database")
	}
	group, err := m.CreateGroupChat("fixture group")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "sample.txt")
	if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	want := map[string]int{}
	for _, ttl := range []int{0, 3600} {
		req := map[string]any{"op": "send", "to": group.UID, "text": "fixture", "files": []string{path}}
		if ttl > 0 {
			req["ttl"] = ttl
		}
		data, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := serveStdio(m, bytes.NewReader(data), &out); err != nil {
			t.Fatal(err)
		}
		var result struct {
			Result struct {
				Message messenger.ChatMessage `json:"message"`
			} `json:"result"`
		}
		if err := json.Unmarshal(out.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		msg := result.Result.Message
		if msg.MsgID == "" || msg.SendError != "" || len(msg.Files) != 1 {
			t.Fatal("stdio did not queue a message and file")
		}
		if ttl == 0 {
			ttl = 86400
		}
		want[msg.MsgID], want[msg.Files[0].FileID] = ttl, 31536000
	}
	m.Shutdown()
	checkQueuedTTL(t, db, want)
	m = open(db)
	if m.Config().ChunkTTL != "1d" {
		t.Fatal("omitted flag overwrote the saved TTL")
	}
	m.Shutdown()
	m = open(db, "--chunk-ttl=1w")
	if m.Config().ChunkTTL != "1w" {
		t.Fatal("explicit reset to 1w was ignored")
	}
	if err := flag.CommandLine.Set("chunk-ttl", "bogus"); err == nil {
		t.Fatal("invalid flag was accepted")
	}
}

func checkQueuedTTL(t *testing.T, db string, want map[string]int) {
	t.Helper()
	st, err := store.New(db)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if len(want) != 4 {
		t.Fatal("expected independent message and file chunks")
	}
	for id, ttl := range want {
		chunks, err := st.GetPendingChunksByMessage(id)
		if err != nil || len(chunks) == 0 {
			t.Fatal("queued chunks missing")
		}
		for _, chunk := range chunks {
			if chunk.TTLSeconds != ttl {
				t.Fatalf("chunk TTL = %d, want %d", chunk.TTLSeconds, ttl)
			}
		}
	}
}
