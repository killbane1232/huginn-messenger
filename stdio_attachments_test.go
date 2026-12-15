package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/killbane1232/huginn-messenger/internal/messenger"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

func TestStdioReportsRejectedFilesAndInvites(t *testing.T) {
	db := filepath.Join(t.TempDir(), "console.db")
	m, err := messenger.New("fixture", muninn.NewClient("rns://0123456789abcdef0123456789abcdef"), db, messenger.WithRNSNetwork(rnstest.NewEndpoint(db)))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	group, err := m.CreateGroupChat("Friends")
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"send", "group-invite"} {
		data, err := json.Marshal(map[string]any{"op": op, "group": group.UID, "to": "unknown", "files": []string{"missing.txt"}})
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err = serveStdio(m, bytes.NewReader(data), &out); err != nil {
			t.Fatal(err)
		}
		var response struct {
			Error  string
			Result struct {
				Status    string
				MessageID string `json:"message_id"`
			}
		}
		if err = json.Unmarshal(out.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if response.Error == "" || response.Result.Status != "failed" || response.Result.MessageID == "" || !strings.Contains(response.Error, response.Result.MessageID) {
			t.Fatalf("missing %s failure or saved id", op)
		}
		if op == "group-invite" && strings.Contains(out.String(), group.SignPrivate) {
			t.Fatal("invitation exposed its payload")
		}
	}
	if len(m.GetMessages("unknown")) != 2 {
		t.Fatal("history lost an attempt")
	}
}
