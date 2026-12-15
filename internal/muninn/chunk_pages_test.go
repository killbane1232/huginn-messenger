package muninn

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

// Exercise the actual in-process request and response codecs with enough
// metadata to exceed both the adapter body and RNS wire limits.
type limitedDirectory struct{}

func (limitedDirectory) Call(ctx context.Context, address, path string, raw []byte) ([]byte, error) {
	result, err := (rnstest.Directory{}).Call(ctx, address, path, raw)
	if len(result) > rnsnet.MaxPayload || len(raw) > rnsnet.MaxPayload {
		return nil, fmt.Errorf("RPC exceeds wire limit")
	}
	return result, err
}

func TestLargeFileChunkPages(t *testing.T) {
	const file = "01234567-1234-1234-1234-0123456789ab"
	const count = (8 << 20) / chunk.ChunkSize
	var records []ChunkRecord
	var writes, reads int
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			writes++
			var req RegisterChunkBatchRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			for _, e := range req.Chunks {
				if e.ChunkIndex != len(records)%count || !e.Persist || e.TTL != 3600 || len(e.Signature) != 88 {
					t.Fatal("metadata mismatch")
				}
				records = append(records, ChunkRecord{FileID: file, ChunkIndex: e.ChunkIndex, SenderID: e.SenderID, PeerID: e.PeerID, Hash: e.Hash, Persist: e.Persist, TTL: e.TTL})
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		reads++
		start, err := strconv.Atoi(r.URL.Query().Get("offset"))
		if err != nil || start >= len(records) {
			t.Fatalf("offset: %d / %v", start, err)
		}
		end := min(start+4096, len(records))
		w.Header().Set("ETag", "v1")
		if end < len(records) {
			w.Header().Set("X-Muninn-Next-Offset", strconv.Itoa(end))
		}
		_ = json.NewEncoder(w).Encode(records[start:end])
	}))
	defer srv.Close()
	c := NewClient(srv.URL)
	c.UseRNS(limitedDirectory{})
	for i := range 2 {
		req := RegisterChunkBatchRequest{Chunks: make([]RegisterChunkBatchEntry, count)}
		for idx := range req.Chunks {
			req.Chunks[idx] = RegisterChunkBatchEntry{ChunkIndex: idx, SenderID: "alice:" + strings.Repeat("a", 44), PeerID: fmt.Sprintf("%032x", i), Persist: true, Signature: strings.Repeat("s", 88), Hash: strings.Repeat("b", 64), TTL: 3600}
		}
		if body, _ := json.Marshal(req); len(body) <= rnsnet.MaxPayload/2 {
			t.Fatal("fixture too small")
		}
		if err := c.RegisterChunks(t.Context(), file, req); err != nil {
			t.Fatal(err)
		}
	}
	got, err := c.GetChunksByFileID(t.Context(), file)
	if err != nil || len(got) != count*2 || writes <= 2 || reads <= 1 {
		t.Fatalf("writes=%d reads=%d records=%d err=%v", writes, reads, len(got), err)
	}
	for i := range got {
		if got[i] != records[i] {
			t.Fatalf("missing metadata at %d", i)
		}
	}
}

func TestChangedChunkPageCannotAdvanceInbox(t *testing.T) {
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("offset") == "0" {
			w.Header().Set("ETag", "first")
			w.Header().Set("X-Muninn-Next-Offset", "1")
		} else {
			w.Header().Set("ETag", "changed")
		}
		_, _ = w.Write([]byte("[{}]"))
	}))
	defer srv.Close()
	got, err := testClient(srv.URL).GetChunksByRecipient(t.Context(), "bob:key", 0)
	if err == nil || got != nil {
		t.Fatal("mixed recipient snapshots")
	}
}
