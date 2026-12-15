package messenger

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestStorageCleanupKeepsOriginalsAndRelayFiles(t *testing.T) {
	dir := t.TempDir()
	db, err := store.New(filepath.Join(dir, "storage.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m := newFileDownloadTestMessenger(db, dir)
	original := filepath.Join(dir, "original.txt")
	download := filepath.Join(dir, "download.txt")
	unrelated := filepath.Join(dir, "unrelated.txt")
	for _, path := range []string{original, unrelated} {
		if err := os.WriteFile(path, []byte("contents"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	message := ChatMessage{MsgID: "message", From: "me", ChatID: "peer", Timestamp: time.Now(), Files: []FileMeta{
		{FileID: "sent", Filename: "original.txt", FilePath: original},
		{FileID: "received", Filename: "download.txt"},
		{FileID: "partial", Filename: "partial.txt"},
	}}
	saveDownloadTestMessage(t, db, message, "peer")
	for _, id := range []string{"received", "partial", "relay"} {
		if _, err := db.TrackFileDownload(id, id+".txt", 2, time.Now(), time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := db.StoreChunk(id, 0, []byte("chunk"), 3600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.publishDownload(context.Background(), "received", filepath.Base(download), []byte("contents")); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkFileDownloadCompleted("relay", unrelated, time.Now()); err != nil {
		t.Fatal(err)
	}
	ctx, _, err := m.beginFileDownload("partial")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.ClearPersonalFileChunks([]string{"partial"}); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != context.Canceled {
		t.Fatal("download not cancelled")
	}
	if err := m.ClearPersonalFileChunks([]string{"received"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(download); err != nil {
		t.Fatal("clearing chunks removed downloaded file")
	}
	items, err := m.GetPersonalFileStorage()
	if err != nil || len(items) != 3 {
		t.Fatalf("storage list: %+v, %v", items, err)
	}
	for _, ids := range [][]string{{"sent"}, {"received", "relay"}} {
		if err := m.DeletePersonalDownloads(ids); err == nil {
			t.Fatalf("unsafe download selection accepted: %v", ids)
		}
	}
	if _, err := os.Stat(download); err != nil {
		t.Fatal("mixed selection partially removed download")
	}
	if err := m.DeletePersonalDownloads([]string{"received"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(download); !os.IsNotExist(err) {
		t.Fatal("download not removed")
	}
	for _, path := range []string{original, unrelated} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("unrelated/original removed: %s", path)
		}
	}
	state, err := db.GetFileDownload("received")
	if err != nil || state.LocalPath != "" || state.CancelledAt == nil {
		t.Fatalf("stale download state: %+v, %v", state, err)
	}
	if data, _ := db.GetChunk("relay", 0); len(data) == 0 {
		t.Fatal("relay chunk removed")
	}
}
