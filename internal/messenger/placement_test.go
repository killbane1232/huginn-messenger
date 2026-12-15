package messenger

import (
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestPlacementStatusSurvivesExpiryAndReopen(t *testing.T) {
	for _, stage := range []string{"queued", "registered", "placed"} {
		t.Run(stage, func(t *testing.T) {
			m := newDeliveryTestMessenger(t, "")
			m.async = newAsyncPool(m.ctx, 0, 1)
			peer := newDeliveryTestMessenger(t, "")
			rememberKeyboardPeer(t, m, peer)
			out, err := m.prepareOutgoing(peer.Key, "offline", nil, 300)
			if err != nil {
				t.Fatal(err)
			}
			id := out.message.MsgID
			read := func(status string) ChatMessage {
				t.Helper()
				msgs, e := m.ReadMessages(peer.Key)
				if e != nil || len(msgs) != 1 || msgs[0].DeliveryStatus != status || msgs[0].MsgID != id {
					t.Fatalf("expected %s, got %+v: %v", status, msgs, e)
				}
				return msgs[0]
			}
			queued := read("queued")
			parts, err := m.store.GetPendingChunksByMessage(id)
			if err != nil || len(parts) != 1 {
				t.Fatal("missing outbox", err)
			}
			if stage != "queued" {
				m.recordPlacement(parts, false)
				if read("registered").DeliveryUpdatedAt <= queued.DeliveryUpdatedAt {
					t.Fatal("missing registration update")
				}
			}
			if stage == "placed" {
				m.recordPlacement(parts, true)
				m.recordPlacement(parts, false)
				read("placed")
			}
			now := time.Now().Add(time.Hour)
			if err := m.store.DeleteExpiredChunks(now); err != nil {
				t.Fatal(err)
			}
			updates, err := m.store.ExpirePending(now)
			if err != nil {
				t.Fatal(err)
			}
			reopenFailedMessageStore(t, m)
			if stage == "placed" {
				if len(updates) != 0 || read("placed").SendError != "" {
					t.Fatal("placed copy marked failed")
				}
				return
			}
			expired := read("expired_unconfirmed")
			if expired.SendError != "delivery_unconfirmed" || len(updates) != 1 {
				t.Fatal("unconfirmed expiry hidden")
			}
			if _, err := m.RetryMessage(id); err != nil {
				t.Fatal(err)
			}
			if retry := read("queued"); retry.DeliveryUpdatedAt <= expired.DeliveryUpdatedAt || retry.SendError != "" || retry.TTLSeconds != 300 {
				t.Fatal("retry did not replace expired attempt")
			}
			m.recordPlacement(parts, true)
			read("queued")
			if pending, err := m.store.GetUnplacedChunks(); err != nil || len(pending) != 1 {
				t.Fatal("stale confirmation applied", err)
			}
			delta, err := m.store.ExportMessagesForStateSync(time.Time{}, time.Now())
			if err != nil || len(delta.Messages) != 1 {
				t.Fatal(err)
			}
			if err := m.sanitizeStateSyncMessages(delta.Messages); err != nil {
				t.Fatal(err)
			}
			if msg, e := decodeHistoryMessage(delta.Messages[0].Data); e != nil || msg.DeliveryStatus != "" {
				t.Fatal("replicated local placement", e)
			}
		})
	}
}

func TestPlacementRequiresEveryChunk(t *testing.T) {
	m := historyDB(t)
	parts := []store.PendingChunk{{FileID: "id", Data: []byte("one"), Hash: "one", CreatedAt: time.Now(), TTLSeconds: 3600}, {FileID: "id", ChunkIndex: 1, Data: []byte("two"), Hash: "two", CreatedAt: time.Now(), TTLSeconds: 3600}}
	if err := m.store.QueueOutgoing("id", "a", "a", "b", []byte(`{"msg_id":"id","delivery_status":"queued"}`), time.Now(), parts); err != nil {
		t.Fatal(err)
	}
	if data, err := m.store.RecordPlacement(parts[:1], true); err != nil || len(data) > 0 {
		t.Fatal("partial placement", err)
	}
	if data, err := m.store.RecordPlacement(parts[1:], true); err != nil || len(data) == 0 {
		t.Fatal("missing placement", err)
	}
}
