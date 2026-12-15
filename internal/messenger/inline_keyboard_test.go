package messenger

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
)

func keyboardFixture() *InlineKeyboardMarkup {
	return &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{
		{{Text: "Карта", CallbackData: "map:2:9"}},
		{{Text: "Вперёд", CallbackData: "move:north"}, {Text: "Назад", CallbackData: "move:south"}},
	}}
}

func rememberKeyboardPeer(t *testing.T, receiver, sender *Messenger) {
	t.Helper()
	if err := receiver.store.StorePeer(sender.Username, sender.Key, crypto.EncodeKey(sender.encPublic), crypto.EncodeKey(sender.signPublic), time.Now(), false); err != nil {
		t.Fatal(err)
	}
}

// Copy encrypted chunks only, then exercise the actual decrypt/store/event path.
func deliverKeyboardChunks(t *testing.T, sender, receiver *Messenger, id string) {
	t.Helper()
	pending, err := sender.store.GetUnplacedChunks()
	if err != nil {
		t.Fatal(err)
	}
	var records []muninn.ChunkRecord
	for _, part := range pending {
		if part.FileID != id {
			continue
		}
		if part.RecipientID != receiver.Key {
			t.Fatal("callback was not addressed to the button author")
		}
		if err := receiver.store.StoreChunk(id, part.ChunkIndex, part.Data, 3600); err != nil {
			t.Fatal(err)
		}
		records = append(records, muninn.ChunkRecord{FileID: id, ChunkIndex: part.ChunkIndex, SenderID: sender.Key, RecipientID: receiver.Key, PeerID: receiver.ID, Hash: chunk.RegisteredHash(part.Data), TTL: 3600})
	}
	if len(records) == 0 {
		t.Fatal("no durable chunks")
	}
	if !receiver.collectAndProcessMessage(id, records) {
		t.Fatal("receive failed")
	}
}

func TestInlineKeyboardEncryptedRoundTripAndHiddenReply(t *testing.T) {
	bot := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	bot.Username = "bot"
	bot.Key = "bot:" + crypto.EncodeKey(bot.signPublic)
	user := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	bot.async = newAsyncPool(bot.ctx, 0, 1)
	user.async = newAsyncPool(user.ctx, 0, 1)
	rememberKeyboardPeer(t, user, bot)
	rememberKeyboardPeer(t, bot, user)
	if err := bot.SendMessageWithMarkup(user.Key, "Пещера", nil, 3600, keyboardFixture()); err != nil {
		t.Fatal(err)
	}
	original := bot.GetMessages(user.Key)[0]
	if err := bot.SendCallback(original.MsgID, 0, 0, 3600); err == nil {
		t.Fatal("own message accepted")
	}
	deliverKeyboardChunks(t, bot, user, original.MsgID)
	reopenFailedMessageStore(t, user)
	history := user.GetMessages(bot.Key)
	if len(history) != 1 || history[0].ReplyMarkup.InlineKeyboard[1][1].CallbackData != "move:south" {
		t.Fatalf("keyboard lost: %+v", history)
	}
	if err := user.AckNotification(original.MsgID); err != nil {
		t.Fatal(err)
	}
	events := user.SubscribeMessages()
	defer user.UnsubscribeMessages(events)
	for _, position := range [][2]int{{-1, 0}, {2, 0}, {0, 1}, {0, -1}} {
		if err := user.SendCallback(original.MsgID, position[0], position[1], 3600); err == nil {
			t.Fatal("invalid position accepted")
		}
	}
	if err := user.SendCallback("missing", 0, 0, 3600); err == nil {
		t.Fatal("missing message accepted")
	}
	if err := user.SendCallback(original.MsgID, 1, 1, 3600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-events:
		t.Fatal("hidden callback published to sender")
	default:
	}
	reopenFailedMessageStore(t, user)
	if history := user.GetMessagesDesc(bot.Key, 1, 0); len(history) != 1 || history[0].MsgID != original.MsgID {
		t.Fatal("hidden callback affected paginated history")
	}
	if history := user.GetMessagesDesc(bot.Key, 1, 1); len(history) != 0 {
		t.Fatal("hidden callback visible after restart")
	}
	if inbox, err := user.PendingNotifications(); err != nil || len(inbox) != 0 {
		t.Fatal("hidden callback entered notifications")
	}
	pending, err := user.store.GetUnplacedChunks()
	if err != nil || len(pending) == 0 {
		t.Fatal("hidden reply lost after restart")
	}
	id := pending[0].FileID
	received := bot.SubscribeMessages()
	defer bot.UnsubscribeMessages(received)
	deliverKeyboardChunks(t, user, bot, id)
	select {
	case msg := <-received:
		if msg.Hidden || msg.CallbackQuery == nil || msg.CallbackQuery.ID != id || msg.CallbackQuery.Data != "move:south" || msg.CallbackQuery.ButtonText != "Назад" || msg.ReplyParameters.MessageID != original.MsgID || msg.From != user.Username {
			t.Fatalf("invalid callback: %+v", msg)
		}
	default:
		t.Fatal("bot received no callback event")
	}
	if inbox, err := bot.PendingNotifications(); err != nil || len(inbox) != 0 {
		t.Fatal("callback should not create a desktop notification")
	}
	if history := bot.GetMessages(user.Key); len(history) != 2 || history[1].CallbackQuery == nil {
		t.Fatal("bot cannot recover callback from history")
	}
	// The same button may be pressed again, with a different callback id.
	if err := user.SendCallback(original.MsgID, 1, 1, 3600); err != nil {
		t.Fatal(err)
	}
	pending, _ = user.store.GetUnplacedChunks()
	ids := map[string]bool{}
	for _, p := range pending {
		ids[p.FileID] = true
	}
	if len(ids) != 2 {
		t.Fatal("repeated press lost its identity")
	}
}

func TestGroupCallbackGoesPrivatelyToButtonAuthor(t *testing.T) {
	user := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	bot := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	bot.Username = "bot"
	bot.Key = "bot:" + crypto.EncodeKey(bot.signPublic)
	user.async = newAsyncPool(user.ctx, 0, 1)
	rememberKeyboardPeer(t, user, bot)
	msg := ChatMessage{From: bot.Username, ChatID: "group", MsgID: "group-message", Timestamp: time.Now(), Text: "Choose", ReplyMarkup: keyboardFixture()}
	data, _ := json.Marshal(msg)
	if err := user.store.SaveMessage(msg.MsgID, bot.Key, bot.Username, msg.ChatID, data, msg.Timestamp); err != nil {
		t.Fatal(err)
	}
	if err := user.store.DeleteChat(bot.Key); err != nil {
		t.Fatal(err)
	}
	if err := user.SendCallback(msg.MsgID, 0, 0, 3600); err != nil {
		t.Fatal(err)
	}
	hidden, _ := user.store.GetHiddenChatIDs()
	if len(hidden) != 1 || hidden[0] != bot.Key {
		t.Fatal("hidden reply reopened bot chat")
	}
	chunks, _ := user.store.GetUnplacedChunks()
	for _, c := range chunks {
		if c.RecipientID != bot.Key {
			t.Fatal("callback leaked to group")
		}
	}
}

func TestKeyboardSurvivesFailedSendAndRetry(t *testing.T) {
	m := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	peer := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	m.async = newAsyncPool(m.ctx, 0, 1)
	if err := m.SendMessageWithMarkup(peer.Key, "Choose", nil, 123, keyboardFixture()); err != nil {
		t.Fatal(err)
	}
	reopenFailedMessageStore(t, m)
	failed := m.GetMessages(peer.Key)[0]
	if failed.SendError == "" || failed.ReplyMarkup == nil {
		t.Fatal("failed send lost keyboard")
	}
	rememberKeyboardPeer(t, m, peer)
	if _, err := m.RetryMessage(failed.MsgID); err != nil {
		t.Fatal(err)
	}
	rememberKeyboardPeer(t, peer, m)
	deliverKeyboardChunks(t, m, peer, failed.MsgID)
	if got := peer.GetMessages(m.Key)[0]; got.ReplyMarkup.InlineKeyboard[0][0].Text != "Карта" {
		t.Fatal("retry lost keyboard")
	}
}

func TestInlineKeyboardValidation(t *testing.T) {
	for _, test := range []struct {
		text, data string
		valid      bool
	}{
		{"Button", "x", true}, {"Button", strings.Repeat("я", 32), true},
		{"Button", strings.Repeat("я", 33), false}, {"", "x", false},
		{"  ", "x", false}, {"Button", "", false}, {"Button", "\xff", false},
	} {
		markup := &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{{{Text: test.text, CallbackData: test.data}}}}
		if (markup.Validate() == nil) != test.valid {
			t.Errorf("validation mismatch for %d bytes", len(test.data))
		}
	}
	if (&InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{{}}}).Validate() == nil {
		t.Fatal("empty row accepted")
	}
}
