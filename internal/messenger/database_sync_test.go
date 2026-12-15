package messenger

import (
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestStateSyncAddsCreatedAndInvitedGroups(t *testing.T) {
	source := newDeliveryTestMessenger(t, "")
	replica := newDeliveryTestMessenger(t, "")
	other := newDeliveryTestMessenger(t, "")
	since := time.Now()
	gc, err := source.CreateGroupChat("Friends")
	if err != nil {
		t.Fatal(err)
	}
	invited, err := other.CreateGroupChat("Invited")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(invited)
	if err != nil {
		t.Fatal(err)
	}
	saveTestInvite(t, source, other.Key, "invite", string(raw))
	if _, err := source.RespondGroupInvitation("invite", true); err != nil {
		t.Fatal(err)
	}
	if _, err = source.prepareOutgoing(gc.UID, "hello", nil, 60); err != nil {
		t.Fatal(err)
	}
	delta, err := source.store.ExportMessagesForStateSync(since, time.Now())
	if err != nil || len(delta.Groups) != 2 || len(delta.Messages) != 2 {
		t.Fatal("incomplete delta", len(delta.Groups), len(delta.Messages), err)
	}
	broken := delta
	broken.Groups = append([]store.GroupChat(nil), delta.Groups...)
	broken.Groups[1].SignPrivate = ""
	if _, err = replica.store.ImportStateSyncDelta(broken); err == nil {
		t.Fatal("invalid group accepted")
	}
	if groups, err := replica.GetGroupChats(); err != nil || len(groups) != 0 {
		t.Fatal("partial group import", err)
	}
	if msgs, err := replica.ReadMessages(gc.UID); err != nil || len(msgs) != 0 {
		t.Fatal("partial history", err)
	}
	for range 2 {
		if _, err = replica.store.ImportStateSyncDelta(delta); err != nil {
			t.Fatal(err)
		}
	}
	if groups, err := replica.GetGroupChats(); err != nil || len(groups) != 2 {
		t.Fatal("missing groups", err)
	}
	if msgs, err := replica.ReadMessages(gc.UID); err != nil || len(msgs) != 1 {
		t.Fatal("missing history", err)
	}
	for _, g := range []*store.GroupChat{gc, invited} {
		msg, err := replica.prepareOutgoing(g.UID, "reply", nil, 60)
		if err != nil || msg.message.SendError != "" {
			t.Fatal("cannot reply", err)
		}
	}
}

func TestDamagedGroupDoesNotBlockInboxAndFreshInviteRepairsIt(t *testing.T) {
	m := newDeliveryTestMessenger(t, "")
	saveTestInvite(t, m, "sender:signature", "malformed", `{"name":"incomplete"}`)
	if err := m.store.AckNotification("malformed"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.store.GetGroupChat(""); err == nil {
		t.Fatal("malformed group stored")
	}
	g, err := m.CreateGroupChat("damaged")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.CreateGroupChat("ok"); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", m.appConfig.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("UPDATE group_chats SET sign_private='' WHERE uid=?", g.UID); err != nil {
		t.Fatal(err)
	}
	if recipients, err := m.inboxRecipients(); err != nil || len(recipients) != 2 {
		t.Fatal("lost direct or healthy group inbox", err)
	}
	invite, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	saveTestInvite(t, m, "sender:signature", "invite", string(invite))
	if _, err := m.RespondGroupInvitation("invite", true); err != nil {
		t.Fatal(err)
	}
	if recipients, err := m.inboxRecipients(); err != nil || len(recipients) != 3 {
		t.Fatal("failed to restore group", err)
	}
	msg := ChatMessage{ChatID: g.UID, MsgID: "unread", Timestamp: time.Now()}
	raw, _ := json.Marshal(msg)
	if err = m.store.SaveMessage(msg.MsgID, "author", "author", msg.ChatID, raw, msg.Timestamp); err != nil {
		t.Fatal(err)
	}
	if err = m.MarkMessageRead(msg.MsgID); err != nil {
		t.Fatal("group receipt must be local", err)
	}
	if rows, err := m.PendingNotifications(); err != nil || len(rows) != 0 {
		t.Fatal("group notification still pending", err)
	}
}
func TestFirstContactVerifiedWithoutDirectory(t *testing.T) {
	a := newDeliveryTestMessenger(t, "")
	b := newDeliveryTestMessenger(t, "")
	a.async = newAsyncPool(a.ctx, 0, 1)
	b.async = newAsyncPool(b.ctx, 0, 1)
	rememberKeyboardPeer(t, a, b)
	msg, err := a.SendMessageResult(b.Key, "Go", nil, 300, keyboardFixture())
	if err != nil {
		t.Fatal(err)
	}
	deliverKeyboardChunks(t, a, b, msg.MsgID)
	if got, err := b.ReadMessages(a.Key); err != nil || len(got) != 1 || got[0].AuthorKey != a.Key || b.IsChunkFailed(msg.MsgID, 0) {
		t.Fatal("first offline message not delivered", err)
	}
}

func TestSyncRecoversLostManifestAndMissingChunk(t *testing.T) {
	m := &Messenger{stateSyncRequested: map[string]syncRequest{}, stateSyncIncoming: map[string]*stateSyncIncomingTransfer{}}
	now := time.Now()
	first, _ := m.beginSyncRequest("peer", now.Add(-syncProgressTimeout))
	second, ok := m.beginSyncRequest("peer", now)
	if !ok || first.RequestID == second.RequestID {
		t.Fatal("lost manifest not retried")
	}
	manifest := protocol.StateSyncManifest{TransferID: "old", RequestID: first.RequestID, ChunkCount: 2, SHA256: "digest", Checkpoint: 1}
	m.handleStateSyncManifest("peer", manifest)
	if m.stateSyncIncoming["peer"] != nil {
		t.Fatal("stale manifest accepted")
	}
	manifest.RequestID = second.RequestID
	manifest.TransferID = "second"
	m.handleStateSyncManifest("peer", manifest)
	m.handleStateSyncChunk("peer", protocol.StateSyncChunk{TransferID: "second", Data: []byte{1}})
	last := m.stateSyncRequested["peer"].progress
	if _, ok = m.beginSyncRequest("peer", last.Add(time.Second)); ok {
		t.Fatal("active transfer retried")
	}
	third, ok := m.beginSyncRequest("peer", last.Add(syncProgressTimeout))
	if !ok || third.RequestID == second.RequestID || m.stateSyncIncoming["peer"] != nil {
		t.Fatal("stalled transfer not retried")
	}
	manifest.RequestID = third.RequestID
	manifest.TransferID = "third"
	m.handleStateSyncManifest("peer", manifest)
	m.handleStateSyncChunk("peer", protocol.StateSyncChunk{TransferID: "second", Index: 1, Data: []byte{2}})
	if transfer := m.stateSyncIncoming["peer"]; transfer == nil || transfer.received != 0 {
		t.Fatal("late chunk mixed into retry")
	}
}

func TestPreviousProfileJobsCannotWriteActiveHistory(t *testing.T) {
	m := newDeliveryTestMessenger(t, "")
	m.peers = []muninn.Peer{{Login: "friend", SignatureKey: "sign", IDS: []string{"source"}}}
	frame := protocol.ChatMessage{From: "source", RecipientKey: "old:key", Text: "private", MsgID: "old"}
	m.processDirect(frame)
	if seen, err := m.store.FindMessageById(frame.MsgID); err != nil || seen {
		t.Fatal("old direct frame", err)
	}
	if m.collectAndProcessMessage("old", []muninn.ChunkRecord{{RecipientID: frame.RecipientKey, FileID: "old", PeerID: m.ID}}) {
		t.Fatal("tracked records for previous account")
	}
	if failed, err := m.store.IsChunkFailed("old", 0); err != nil || failed {
		t.Fatal("old retry state", err)
	}
	frame.RecipientKey = m.Key
	m.processDirect(frame)
	if seen, err := m.store.FindMessageById(frame.MsgID); err != nil || !seen {
		t.Fatal("current frame missing", err)
	}
	m.queueAttachment(FileMeta{FileID: "file", Filename: "old", TotalChunks: 1}, "friend:sign", "")
	pd := m.pendingFileDownloads["file"]
	clear(m.pendingFileDownloads)
	m.processQueuedFile(pd)
	if _, err := m.store.GetFileDownload("file"); err != sql.ErrNoRows {
		t.Fatal("stale attachment job persisted", err)
	}
}
