package store

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"
)

func TestPersonalChunkSelectionProtectsRelayPayloads(t *testing.T) {
	db, err := New(filepath.Join(t.TempDir(), "storage.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, id := range []string{"sent", "received", "relay", "message"} {
		if err := db.StoreChunk(id, 0, []byte("payload"), 3600); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"sent", "received"} {
		data, _ := json.Marshal(map[string]any{"files": []map[string]string{{"file_id": id, "filename": id + ".txt"}}})
		if err := db.SaveMessage("msg-"+id, "peer", "sender", "chat", data, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.StorePendingChunk(&PendingChunk{FileID: "sent", ChunkIndex: 0, Data: []byte("payload"), CreatedAt: time.Now(), TTLSeconds: 3600}); err != nil {
		t.Fatal(err)
	}
	if err := db.StoreFailedChunk("received", 0, "me", 3600); err != nil {
		t.Fatal(err)
	}
	items, err := db.ListPersonalFileStorage()
	if err != nil || len(items) != 2 {
		t.Fatalf("personal list = %+v, %v", items, err)
	}
	for _, item := range items {
		if item.ChunkCount != 1 {
			t.Fatalf("duplicate payload counted twice: %+v", item)
		}
		if item.FileID == "sent" && item.ChunkBytes != 14 {
			t.Fatalf("pending bytes missing: %+v", item)
		}
	}
	for _, ids := range [][]string{nil, {"sent", "relay"}, {"message"}, {"unknown"}} {
		if err := db.ClearPersonalFileChunks(ids); err == nil {
			t.Fatalf("unsafe selection accepted: %v", ids)
		}
	}
	if data, _ := db.GetChunk("sent", 0); len(data) == 0 {
		t.Fatal("mixed selection partially deleted a personal file")
	}
	if err := db.ClearPersonalFileChunks([]string{"sent"}); err != nil {
		t.Fatal(err)
	}
	if data, _ := db.GetChunk("sent", 0); len(data) != 0 {
		t.Fatal("sent chunks remain in fallback storage")
	}
	for _, id := range []string{"received", "relay", "message"} {
		if data, _ := db.GetChunk(id, 0); len(data) == 0 {
			t.Fatalf("unselected payload %s deleted", id)
		}
	}
	if err := db.ClearPersonalFileChunks([]string{"received"}); err != nil {
		t.Fatal(err)
	}
	if failed, err := db.IsChunkFailed("received", 0); failed || err != nil {
		t.Fatal("download retry remains")
	}
	if err := db.StoreChunk("received", 0, []byte("late reply"), 3600); err != nil {
		t.Fatal(err)
	}
	if data, _ := db.GetChunk("received", 0); len(data) != 0 {
		t.Fatal("late reply repopulated cleared chunks")
	}
	if _, err := db.GetMessage("msg-sent"); err != nil {
		t.Fatal("history was removed")
	}
}
