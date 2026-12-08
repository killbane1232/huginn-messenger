package store

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"
)

func TestReplicationKeepsNewestRevisionAndLocalAttachments(t *testing.T) {
	for _, snapshot := range []bool{false, true} {
		s, err := New(filepath.Join(t.TempDir(), "edits.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		original := []byte(`{"msg_id":"m","from":"alice","text":"zero","timestamp":"2026-01-01T00:00:00Z","files":[{"file_id":"f","file_path":"/local/file"}]}`)
		if err := s.SaveMessage("m", "alice:key", "alice", "alice:key", original, time.Now()); err != nil {
			t.Fatal(err)
		}
		for _, version := range []struct {
			revision int
			id, text string
		}{{2, "b", "latest"}, {1, "z", "old"}, {2, "a", "losing tie"}, {0, "", "original"}, {2, "b", "duplicate"}} {
			data, _ := json.Marshal(map[string]any{"text": version.text, "revision": version.revision, "revision_id": version.id, "files": []any{map[string]any{"file_id": "f"}}})
			records := []ReplicatedMessage{{MessageUID: "m", Login: "alice:key", SenderLogin: "alice", ChatID: "alice:key", Data: data}}
			if snapshot {
				err = s.ImportReplicationSnapshot(ReplicationSnapshot{Version: 1, Messages: records})
			} else {
				_, err = s.ImportStateSyncMessages(records)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		data, _ := s.GetMessage("m")
		var got struct {
			Text     string
			Revision int
			Files    []struct {
				FilePath string `json:"file_path"`
			}
		}
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		if got.Text != "latest" || got.Revision != 2 || got.Files[0].FilePath != "/local/file" {
			t.Fatalf("snapshot=%v: stale import or lost path: %s", snapshot, data)
		}
	}
}

func TestDeletedMessageCannotBeRestoredByAnEarlyEdit(t *testing.T) {
	s, err := New(filepath.Join(t.TempDir(), "edits.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	data := []byte(`{"text":"original","author_key":"alice:key"}`)
	if err := s.SaveMessage("m", "alice:key", "alice", "chat", data, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteChat("chat"); err != nil {
		t.Fatal(err)
	}
	_, changed, err := s.ReceiveMessageEdit("edit", "alice:key", "chat", "me:key", MessageEdit{MessageID: "m", Revision: 1, RevisionID: "edit", Text: "edited"})
	if err != nil || changed {
		t.Fatal("edit restored deletion", err)
	}
	var pending int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM pending_message_edits`).Scan(&pending); err != nil || pending != 0 {
		t.Fatal("deleted message retained early edit", err)
	}
	if found, _ := s.FindMessageById("edit"); !found {
		t.Fatal("ignored edit has no receipt")
	}
}
