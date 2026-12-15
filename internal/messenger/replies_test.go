package messenger

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
)

func TestOrdinaryReplyDeliveryAndEdit(t *testing.T) {
	for _, kind := range []string{"direct", "group", "saved", "file", "sticker"} {
		t.Run(kind, func(t *testing.T) {
			sender, receiver, original := editTestPair(t)
			receiver.downloadsDir = t.TempDir()
			chatID, incomingChat := receiver.Key, sender.Key
			if kind == "group" {
				group, err := sender.CreateGroupChat("reply group")
				if err != nil {
					t.Fatal(err)
				}
				if err := receiver.store.CreateGroupChat(group); err != nil {
					t.Fatal(err)
				}
				chatID, incomingChat = group.UID, group.UID
			} else if kind == "saved" {
				chatID, incomingChat = SavedMessagesChatID, SavedMessagesChatID
			}
			if kind == "group" || kind == "saved" {
				var err error
				original, err = sender.SendMessageResult(chatID, "original", nil, 3600, nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			var files []string
			body := "reply"
			if kind == "file" {
				path := filepath.Join(t.TempDir(), "reply.txt")
				if err := os.WriteFile(path, []byte("attachment"), 0600); err != nil {
					t.Fatal(err)
				}
				files = []string{path}
				body = ""
			} else if kind == "sticker" {
				body = "(^_^)"
			}
			events := sender.SubscribeMessages()
			defer sender.UnsubscribeMessages(events)
			reply, err := sender.SendMessageWithOptions(chatID, body, files, 3600, MessageOptions{ReplyParameters: &ReplyParameters{MessageID: original.MsgID}})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case event := <-events:
				if event.Hidden || event.CallbackQuery != nil || event.ReplyParameters.MessageID != original.MsgID {
					t.Fatal("ordinary reply hidden or metadata lost")
				}
			default:
				t.Fatal("ordinary reply missing from sender events")
			}
			editedText := "edited reply"
			edited, err := sender.EditMessage(EditMessageRequest{MessageID: reply.MsgID, Text: &editedText})
			if err != nil {
				t.Fatal(err)
			}
			if kind == "saved" {
				receiver = sender
			} else {
				pending, err := sender.store.GetUnplacedChunks()
				if err != nil {
					t.Fatal(err)
				}
				if kind == "file" {
					for _, part := range pending {
						if part.FileID == reply.Files[0].FileID {
							if err := receiver.store.StoreChunk(part.FileID, part.ChunkIndex, part.Data, 3600); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
				// An edit may arrive before the reply and before its referenced message.
				for _, id := range []string{edited.RevisionID, reply.MsgID} {
					var records []muninn.ChunkRecord
					for _, part := range pending {
						if part.FileID != id {
							continue
						}
						if err := receiver.store.StoreChunk(id, part.ChunkIndex, part.Data, 3600); err != nil {
							t.Fatal(err)
						}
						records = append(records, muninn.ChunkRecord{FileID: id, ChunkIndex: part.ChunkIndex, SenderID: sender.Key, RecipientID: part.RecipientID, PeerID: receiver.ID, Hash: chunk.RegisteredHash(part.Data), TTL: 3600})
					}
					if len(records) == 0 || !receiver.collectAndProcessMessage(id, records) {
						t.Fatal("reply delivery failed")
					}
				}
			}
			reopenFailedMessageStore(t, receiver)
			var found bool
			for _, got := range receiver.GetMessages(incomingChat) {
				if got.MsgID != reply.MsgID {
					continue
				}
				found = true
				if got.Hidden || got.CallbackQuery != nil || got.ReplyParameters == nil || got.ReplyParameters.MessageID != original.MsgID || got.Text != editedText || got.Revision != 1 || len(got.Files) != len(files) {
					t.Fatalf("reply not preserved: %+v", got)
				}
			}
			if !found {
				t.Fatal("reply missing from history")
			}
		})
	}
}

func TestReplySurvivesFailedSendAndRetry(t *testing.T) {
	sender := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	receiver := newDeliveryTestMessenger(t, "rns://00000000000000000000000000000000")
	sender.async = newAsyncPool(sender.ctx, 0, 1)
	msg, err := sender.SendMessageWithOptions(receiver.Key, "reply", nil, 3600, MessageOptions{ReplyParameters: &ReplyParameters{MessageID: "original"}})
	if err != nil || msg.SendError == "" {
		t.Fatalf("expected saved failure: %v", err)
	}
	reopenFailedMessageStore(t, sender)
	rememberKeyboardPeer(t, sender, receiver)
	rememberKeyboardPeer(t, receiver, sender)
	if _, err := sender.RetryMessage(msg.MsgID); err != nil {
		t.Fatal(err)
	}
	deliverKeyboardChunks(t, sender, receiver, msg.MsgID)
	got := receiver.GetMessages(sender.Key)[0]
	if got.ReplyParameters == nil || got.ReplyParameters.MessageID != "original" {
		t.Fatal("retry lost reply")
	}
	for _, id := range []string{"", "  ", "\xff"} {
		if _, err := sender.SendMessageWithOptions(receiver.Key, "invalid", nil, 3600, MessageOptions{ReplyParameters: &ReplyParameters{MessageID: id}}); err == nil {
			t.Fatal("invalid reply accepted")
		}
	}
}
