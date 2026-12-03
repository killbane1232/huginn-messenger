package webrtc

import (
	"encoding/json"
	"testing"

	pion "github.com/pion/webrtc/v4"
)

// Requeueing RNS dispatch into the application pool deadlocked a 128-chunk
// attachment when all workers tried to submit to their own full queue.
func TestRNSWorkerDoesNotResubmitChunkData(t *testing.T) {
	stored := false
	m := &Manager{
		submit: func(func()) bool { t.Fatal("nested submission from RNS worker"); return false },
		chunkStore: func(peer string, req ChunkStoreRequest) error {
			if peer != "sender" || req.FileID != "file" || string(req.Data) != "ciphertext" {
				t.Fatalf("unexpected chunk: %+v", req)
			}
			stored = true
			return nil
		},
	}
	data, _ := json.Marshal(ChunkStoreRequest{FileID: "file", Data: []byte("ciphertext")})
	raw, _ := json.Marshal(envelope{Type: MsgTypeChunkData, Data: data})
	m.onMessage("sender", pion.DataChannelMessage{Data: raw}, true)
	if !stored {
		t.Fatal("chunk was not stored")
	}
}
