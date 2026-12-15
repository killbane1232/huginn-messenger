package messenger

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

func saveTestInvite(t *testing.T, m *Messenger, author, id, raw string) ChatMessage {
	t.Helper()
	msg := ChatMessage{AuthorKey: author, From: "sender", ChatID: author, MsgID: id, Timestamp: time.Now().UTC(), Text: invitePrefix + raw}
	if _, err := m.saveIncomingMessage(&msg); err != nil {
		t.Fatal(err)
	}
	return msg
}

func testGroupWire(t *testing.T, sender *Messenger) (*store.GroupChat, string) {
	t.Helper()
	g, err := sender.CreateGroupChat("Friends")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	return g, string(raw)
}

func checkInvitationPrivacy(t *testing.T, group *store.GroupChat, payload []byte) {
	t.Helper()
	for _, secret := range []string{invitePrefix, group.EncPrivate, group.SignPrivate, "sign_private", "enc_private"} {
		if bytes.Contains(payload, []byte(secret)) {
			t.Fatal("invitation credentials exposed to client")
		}
	}
}

func reopenInvitationStore(t *testing.T, m *Messenger) {
	t.Helper()
	if err := m.store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.New(m.appConfig.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	m.store = reopened
}

func TestGroupInvitationRequiresDurableConsent(t *testing.T) {
	sender, recipient := newDeliveryTestMessenger(t, ""), newDeliveryTestMessenger(t, "")
	group, raw := testGroupWire(t, sender)
	recipient.store.EnableBotUpdates("bot")
	msg := saveTestInvite(t, recipient, sender.Key, "invite", raw)
	if msg.GroupInvitation == nil || msg.GroupInvitation.Status != store.InvitationPending || msg.Text != group.Name || msg.GroupInvitation.UID != group.UID {
		t.Fatal("missing invitation receipt")
	}
	if _, changed, err := recipient.store.ReceiveMessageEdit("edit", sender.Key, sender.Key, recipient.Key, store.MessageEdit{MessageID: msg.MsgID, Revision: 3, Text: "other"}); err != nil || changed {
		t.Fatal("edited invitation", err)
	}
	reopenInvitationStore(t, recipient)
	recipient.store.EnableBotUpdates("bot")
	pending, err := recipient.GetGroupInvitations()
	if err != nil || len(pending) != 1 || pending[0].MsgID != msg.MsgID {
		t.Fatal("pending invitation lost", err)
	}
	page, err := recipient.ReadHistoryPage(sender.Key, 10, "")
	if err != nil || len(page.Messages) != 1 || page.Messages[0].Text != group.Name {
		t.Fatal("unexpected invitation in history", err)
	}
	public, err := json.Marshal([]any{page, pending})
	if err != nil {
		t.Fatal(err)
	}
	checkInvitationPrivacy(t, group, public)
	alerts, err := recipient.PendingNotifications()
	if err != nil || len(alerts) != 1 {
		t.Fatal("missing alert", err)
	}
	checkInvitationPrivacy(t, group, alerts[0])
	event, err := recipient.store.BotUpdate(store.BotRequest{Action: "poll", Consumer: "bot"})
	if err != nil || event.Event == nil {
		t.Fatal("missing bot update", err)
	}
	checkInvitationPrivacy(t, group, event.Event.Data)
	snapshot, err := recipient.store.ExportReplicationSnapshot()
	if err != nil || len(snapshot.Messages) != 0 || len(snapshot.Groups) != 0 {
		t.Fatal("pending invitation exported", err)
	}
	if keys, err := recipient.inboxRecipients(); err != nil || len(keys) != 1 {
		t.Fatal("subscribed before consent", err)
	}

	ch := recipient.SubscribeMessages()
	defer recipient.UnsubscribeMessages(ch)
	accepted, err := recipient.RespondGroupInvitation(msg.MsgID, true)
	if err != nil || accepted.GroupInvitation.Status != store.InvitationAccepted || accepted.Revision != 1 || accepted.RevisionID == "" {
		t.Fatal("acceptance failed", err)
	}
	select {
	case update := <-ch:
		if !update.IsEdit || update.MsgID != msg.MsgID || update.RevisionID != accepted.RevisionID {
			t.Fatal("incorrect invitation event")
		}
	default:
		t.Fatal("missing edited invitation event")
	}
	reopenInvitationStore(t, recipient)
	again, err := recipient.RespondGroupInvitation(msg.MsgID, true)
	if err != nil || again.RevisionID != accepted.RevisionID || len(ch) != 0 {
		t.Fatal("second acceptance not idempotent", err)
	}
	if _, err := recipient.RespondGroupInvitation(msg.MsgID, false); !errors.Is(err, store.ErrInvitationConflict) {
		t.Fatal("decision was reversible", err)
	}
	if pending, err := recipient.GetGroupInvitations(); err != nil || len(pending) != 0 {
		t.Fatal("receipt stayed pending", err)
	}
	if alerts, err := recipient.PendingNotifications(); err != nil || len(alerts) != 0 {
		t.Fatal("alert stayed pending", err)
	}
	if keys, err := recipient.inboxRecipients(); err != nil || len(keys) != 2 {
		t.Fatal("missing group subscription", err)
	}
	if groups, err := recipient.GetGroupChats(); err != nil || len(groups) != 1 || groups[0].UID != group.UID {
		t.Fatal("wrong accepted group", err)
	}
}

func TestGroupInvitationRejectReplayDeleteAndMalformedInput(t *testing.T) {
	sender, recipient := newDeliveryTestMessenger(t, ""), newDeliveryTestMessenger(t, "")
	group, raw := testGroupWire(t, sender)
	msg := saveTestInvite(t, recipient, sender.Key, "decline", raw)
	if reply, err := recipient.RespondGroupInvitation(msg.MsgID, false); err != nil || reply.GroupInvitation.Status != store.InvitationDeclined {
		t.Fatal("decline failed", err)
	}
	reopenInvitationStore(t, recipient)
	if _, err := recipient.RespondGroupInvitation(msg.MsgID, true); !errors.Is(err, store.ErrInvitationConflict) {
		t.Fatal("reversed decline", err)
	}
	saveTestInvite(t, recipient, sender.Key, "deleted", raw)
	if err := recipient.store.DeleteChat(sender.Key); err != nil {
		t.Fatal(err)
	}
	if _, err := recipient.RespondGroupInvitation("deleted", true); !errors.Is(err, store.ErrInvitationNotFound) {
		t.Fatal("deleted invitation accepted", err)
	}
	recipient.autoAcceptGroupInvites = true
	replay := ChatMessage{MsgID: "deleted", AuthorKey: sender.Key, ChatID: sender.Key, Text: invitePrefix + raw, Timestamp: time.Now()}
	if _, err := recipient.saveIncomingMessage(&replay); !errors.Is(err, store.ErrDeletedMessage) {
		t.Fatal("deleted invitation was replayed", err)
	}
	badKey, badUID := *group, *group
	badKey.SignPrivate = group.EncPrivate
	badUID.UID = "bad-id"
	combined, _ := json.Marshal(badKey)
	malformed, _ := json.Marshal(badUID)
	for id, payload := range map[string]string{"badKey": string(combined), "badID": string(malformed), "truncated": raw[:len(raw)-1], "group": raw, "buttons": raw} {
		candidate := ChatMessage{MsgID: id, AuthorKey: sender.Key, ChatID: sender.Key, Text: invitePrefix + payload, Timestamp: time.Now()}
		if id == "group" {
			candidate.ChatID = group.UID
		}
		if id == "buttons" {
			candidate.ReplyMarkup = &InlineKeyboardMarkup{}
		}
		data, err := recipient.saveIncomingMessage(&candidate)
		if err != nil || candidate.GroupInvitation == nil || candidate.GroupInvitation.Status != store.InvitationInvalid || candidate.Text != "" {
			t.Fatal("bad invitation", id, err)
		}
		checkInvitationPrivacy(t, group, data)
		if _, err := recipient.RespondGroupInvitation(id, true); !errors.Is(err, store.ErrInvitationInvalid) {
			t.Fatal("accepted invalid invitation", err)
		}
	}
	if groups, err := recipient.GetGroupChats(); err != nil || len(groups) != 0 {
		t.Fatal("joined a group without consent", err)
	}
	if got := saveTestInvite(t, recipient, sender.Key, "bot", raw); got.GroupInvitation.Status != store.InvitationAccepted {
		t.Fatal("bot auto-accept failed")
	}
	if groups, err := recipient.GetGroupChats(); err != nil || len(groups) != 1 {
		t.Fatal("bot did not join", err)
	}
}

func TestGroupInvitationConcurrentDecisions(t *testing.T) {
	sender, recipient := newDeliveryTestMessenger(t, ""), newDeliveryTestMessenger(t, "")
	_, raw := testGroupWire(t, sender)
	saveTestInvite(t, recipient, sender.Key, "invite", raw)
	results := make(chan error, 2)
	for _, accept := range []bool{false, true} {
		go func() { _, err := recipient.RespondGroupInvitation("invite", accept); results <- err }()
	}
	a, b := <-results, <-results
	if (a != nil || b != store.ErrInvitationConflict) && (b != nil || a != store.ErrInvitationConflict) {
		t.Fatalf("expected one successful decision, got %v and %v", a, b)
	}
}

func TestFailedGroupInvitationKeepsOnlyReceipt(t *testing.T) {
	sender := newDeliveryTestMessenger(t, "")
	group, raw := testGroupWire(t, sender)
	if _, err := sender.SendMessageResult("unknown", invitePrefix+raw, nil, 0, nil); !errors.Is(err, store.ErrInvitationInvalid) {
		t.Fatal("allowed reserved raw payload", err)
	}
	id, err := sender.InviteToGroupChatResult(group.UID, "unknown")
	if err == nil || id == "" {
		t.Fatal("missing failed invite")
	}
	data, err := sender.store.GetMessage(id)
	if err != nil {
		t.Fatal(err)
	}
	checkInvitationPrivacy(t, group, data)
	var receipt ChatMessage
	if json.Unmarshal(data, &receipt) != nil || receipt.GroupInvitation == nil || receipt.GroupInvitation.Status != store.InvitationSent || receipt.SendError == "" {
		t.Fatal("missing retry metadata")
	}
}
