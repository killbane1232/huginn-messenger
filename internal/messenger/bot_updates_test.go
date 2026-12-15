package messenger

import (
	"encoding/json"
	"testing"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestBotEditPreconditionsAndEarlyEdit(t *testing.T) {
	sender, receiver, original := editTestPair(t)
	receiver.store.EnableBotUpdates("receiver")
	sender.store.EnableBotUpdates("sender")
	text := "fixture edit"
	if _, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &text, ExpectedRevisionID: "other"}); err == nil {
		t.Fatal("unpaired revision ID accepted")
	}
	zero := int64(0)
	first, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &text, ExpectedRevision: &zero})
	if err != nil {
		t.Fatal(err)
	}
	deliverKeyboardChunks(t, sender, receiver, first.RevisionID)
	deliverKeyboardChunks(t, sender, receiver, original.MsgID)
	second, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &text})
	if err != nil {
		t.Fatal(err)
	}
	deliverKeyboardChunks(t, sender, receiver, second.RevisionID)
	deliverKeyboardChunks(t, sender, receiver, second.RevisionID)
	for _, m := range []*Messenger{sender, receiver} {
		for i := range 2 {
			update, err := m.BotUpdate(store.BotRequest{Consumer: "fixture", Action: "poll"})
			want := "message_edited"
			if i == 0 && m == receiver {
				want = "message"
			}
			var payload ChatMessage
			if err != nil || update.Event == nil || update.Event.Type != want || json.Unmarshal(update.Event.Data, &payload) != nil || payload.MsgID != original.MsgID || payload.Revision != int64(i+1) {
				t.Fatalf("wrong event or revision at index %d", i)
			}
			if _, err := m.BotUpdate(store.BotRequest{Consumer: "fixture", Action: "ack", ID: update.ID}); err != nil {
				t.Fatal(err)
			}
		}
		if update, err := m.BotUpdate(store.BotRequest{Consumer: "fixture", Action: "poll"}); err != nil || update.Event != nil {
			t.Fatal("stale edit generated a duplicate")
		}
	}
}
