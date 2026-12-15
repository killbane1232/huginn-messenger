package messenger

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

func editTestPair(t *testing.T) (*Messenger, *Messenger, *ChatMessage) {
	t.Helper()
	sender := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	receiver := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	sender.Username, sender.Key = "author", "author:"+crypto.EncodeKey(sender.signPublic)
	sender.async = newAsyncPool(sender.ctx, 0, 1)
	receiver.async = newAsyncPool(receiver.ctx, 0, 1)
	rememberKeyboardPeer(t, sender, receiver)
	rememberKeyboardPeer(t, receiver, sender)
	msg, err := sender.SendMessageResult(receiver.Key, "original", nil, 3600, keyboardFixture())
	if err != nil {
		t.Fatal(err)
	}
	return sender, receiver, msg
}

func TestMessageEditsArriveBeforeOriginalAndOutOfOrder(t *testing.T) {
	sender, receiver, original := editTestPair(t)
	first, second := "edit one", "edit two"
	a, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &first})
	if err != nil {
		t.Fatal(err)
	}
	b, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &second, ReplyMarkup: json.RawMessage(`{"inline_keyboard":[]}`)})
	if err != nil {
		t.Fatal(err)
	}
	if a.Revision != 1 || b.Revision != 2 || b.MsgID != original.MsgID || !b.Timestamp.Equal(original.Timestamp) {
		t.Fatal("edit changed identity or creation time")
	}
	events := receiver.SubscribeMessages()
	defer receiver.UnsubscribeMessages(events)
	deliverKeyboardChunks(t, sender, receiver, b.RevisionID)
	if history := receiver.GetMessages(sender.Key); len(history) != 0 {
		t.Fatal("edit created a message before authenticating original")
	}
	reopenFailedMessageStore(t, receiver)
	deliverKeyboardChunks(t, sender, receiver, original.MsgID)
	history := receiver.GetMessages(sender.Key)
	if len(history) != 1 || history[0].Text != second || history[0].Revision != 2 || len(history[0].ReplyMarkup.InlineKeyboard) != 0 {
		t.Fatalf("early edit lost: %+v", history)
	}
	event := <-events
	if event.Text != second || event.IsEdit {
		t.Fatal("initial arrival should publish the current version once")
	}
	deliverKeyboardChunks(t, sender, receiver, a.RevisionID)
	deliverKeyboardChunks(t, sender, receiver, b.RevisionID)
	reopenFailedMessageStore(t, receiver)
	if history := receiver.GetMessages(sender.Key); len(history) != 1 || history[0].Text != second {
		t.Fatal("old edit reverted newer version")
	}
	select {
	case <-events:
		t.Fatal("stale edit emitted an event")
	default:
	}
	if _, err := receiver.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &first}); err == nil {
		t.Fatal("recipient edited another author's message")
	}
	if err := receiver.SendCallback(original.MsgID, 0, 0, 3600); err == nil {
		t.Fatal("removed keyboard was still clickable")
	}
}

func TestEditLiveDeliveryAndConcurrentLocalCalls(t *testing.T) {
	sender, receiver, original := editTestPair(t)
	deliverKeyboardChunks(t, sender, receiver, original.MsgID)
	_ = receiver.AckNotification(original.MsgID)
	events := receiver.SubscribeMessages()
	defer receiver.UnsubscribeMessages(events)
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			text := fmt.Sprint(i)
			_, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &text})
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	latest := sender.GetMessages(receiver.Key)[0]
	if latest.Revision != 20 {
		t.Fatalf("concurrent revisions: %d", latest.Revision)
	}
	deliverKeyboardChunks(t, sender, receiver, latest.RevisionID)
	event := <-events
	if !event.IsEdit || event.Revision != 20 || event.MsgID != original.MsgID {
		t.Fatal("live edit did not replace original")
	}
	if notices, _ := receiver.PendingNotifications(); len(notices) != 0 {
		t.Fatal("edit generated a new notification")
	}
	stale := int64(0)
	text := "stale draft"
	if _, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &text, ExpectedRevision: &stale}); !errors.Is(err, store.ErrMessageConflict) {
		t.Fatalf("stale draft accepted: %v", err)
	}
}

func TestEditRejectsWrongAuthorAndKeepsLocalAndFailedMessages(t *testing.T) {
	sender, receiver, original := editTestPair(t)
	deliverKeyboardChunks(t, sender, receiver, original.MsgID)
	attack := store.MessageEdit{MessageID: original.MsgID, Revision: 999, RevisionID: uuid.NewString(), EditedAt: original.Timestamp, Text: "forged", ReplyMarkup: json.RawMessage(`null`)}
	if err := receiver.receiveMessageEdit(attack.RevisionID, "mallory:key", sender.Key, &attack); err != nil {
		t.Fatal(err)
	}
	if receiver.GetMessages(sender.Key)[0].Text != "original" {
		t.Fatal("another author replaced the message")
	}
	for _, chat := range []string{SavedMessagesChatID, "missing:key"} {
		msg, err := sender.SendMessageResult(chat, "draft", nil, 3600, nil)
		if err != nil {
			t.Fatal(err)
		}
		text := "edited draft"
		updated, err := sender.EditMessage(EditMessageRequest{MessageID: msg.MsgID, Text: &text})
		if err != nil {
			t.Fatal(err)
		}
		reopenFailedMessageStore(t, sender)
		if latest := sender.GetMessages(chat)[0]; latest.Text != text || latest.Revision != 1 || latest.SendError != msg.SendError || latest.MsgID != updated.MsgID {
			t.Fatal("local edit not durable")
		}
	}
}

func TestStaleKeyboardPressCannotSelectReplacementButton(t *testing.T) {
	sender, receiver, original := editTestPair(t)
	deliverKeyboardChunks(t, sender, receiver, original.MsgID)
	revised, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, ReplyMarkup: json.RawMessage(`{"inline_keyboard":[[{"text":"Different","callback_data":"different"}]]}`)})
	if err != nil {
		t.Fatal(err)
	}
	deliverKeyboardChunks(t, sender, receiver, revised.RevisionID)
	zero := int64(0)
	if err := receiver.SendCallbackRequest(CallbackRequest{MessageID: original.MsgID, ExpectedRevision: &zero}, 3600); !errors.Is(err, store.ErrMessageConflict) {
		t.Fatalf("stale row accepted: %v", err)
	}
	if err := receiver.SendCallbackRequest(CallbackRequest{MessageID: original.MsgID, ExpectedRevision: &revised.Revision, ExpectedRevisionID: revised.RevisionID}, 3600); err != nil {
		t.Fatal(err)
	}
	pending, _ := receiver.store.GetUnplacedChunks()
	if len(pending) != 1 {
		t.Fatalf("queued %d callback chunks", len(pending))
	}
	deliverKeyboardChunks(t, receiver, sender, pending[0].FileID)
	messages := sender.GetMessages(receiver.Key)
	found := false
	for _, msg := range messages {
		if msg.CallbackQuery != nil {
			found = true
			if msg.CallbackQuery.Data != "different" || msg.CallbackQuery.MessageRevision != 1 {
				t.Fatal("wrong callback version")
			}
		}
	}
	if !found {
		t.Fatal("missing callback")
	}
}

func TestGroupMessageEditEncryptedDelivery(t *testing.T) {
	sender, receiver, _ := editTestPair(t)
	group, err := sender.CreateGroupChat("editable group")
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.store.CreateGroupChat(group); err != nil {
		t.Fatal(err)
	}
	original, err := sender.SendMessageResult(group.UID, "group original", nil, 3600, nil)
	if err != nil {
		t.Fatal(err)
	}
	changed := "group edited"
	revised, err := sender.EditMessage(EditMessageRequest{MessageID: original.MsgID, Text: &changed})
	if err != nil {
		t.Fatal(err)
	}
	pending, err := sender.store.GetUnplacedChunks()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{revised.RevisionID, original.MsgID} {
		var records []muninn.ChunkRecord
		for _, part := range pending {
			if part.FileID != id {
				continue
			}
			if err := receiver.store.StoreChunk(id, part.ChunkIndex, part.Data, 3600); err != nil {
				t.Fatal(err)
			}
			records = append(records, muninn.ChunkRecord{FileID: id, ChunkIndex: part.ChunkIndex, SenderID: sender.Key, RecipientID: group.UID + ":" + group.SignPublic, PeerID: receiver.ID, Hash: chunk.RegisteredHash(part.Data), TTL: 3600})
		}
		if len(records) == 0 || !receiver.collectAndProcessMessage(id, records) {
			t.Fatal("group delivery failed")
		}
	}
	history := receiver.GetMessages(group.UID)
	if len(history) != 1 || history[0].Text != changed || history[0].AuthorKey != sender.Key {
		t.Fatalf("group edit lost: %+v", history)
	}
}
