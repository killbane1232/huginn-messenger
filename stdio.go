package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"

	"github.com/killbane1232/huginn-messenger/internal/messenger"
)

// Local JSON-lines control for headless use and integration tests. It does not
// listen on a network port. GUI callers continue to use the existing C ABI.
func serveStdio(m *messenger.Messenger, input io.Reader, output io.Writer) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	encoder := json.NewEncoder(output)
	for scanner.Scan() {
		var req struct {
			ID          string                          `json:"id"`
			Op          string                          `json:"op"`
			To          string                          `json:"to"`
			Text        string                          `json:"text"`
			Files       []string                        `json:"files"`
			TTL         int                             `json:"ttl"`
			Edit        messenger.EditMessageRequest    `json:"edit"`
			ReplyMarkup *messenger.InlineKeyboardMarkup `json:"reply_markup"`
			Group       string                          `json:"group"`
		}
		err := json.Unmarshal(scanner.Bytes(), &req)
		var result any
		if err == nil {
			switch req.Op {
			case "info":
				result = map[string]any{"peer_id": m.ID, "key": m.Key, "config": m.Config(), "connected": m.IsMuninnConnected()}
			case "peers":
				result = m.SearchPeers(req.Text)
			case "send":
				var msg *messenger.ChatMessage
				msg, err = m.SendMessageResult(req.To, req.Text, req.Files, req.TTL, req.ReplyMarkup)
				if err == nil {
					result = map[string]any{"status": "queued", "message_id": msg.MsgID, "message": msg}
				}
			case "edit":
				result, err = m.EditMessage(req.Edit)
			case "history":
				result = m.GetMessages(req.To)
			case "groups":
				result, err = m.GetGroupChats()
			case "chunk-count":
				result, err = m.StoredChunkCount(req.Group)
			case "group-create":
				result, err = m.CreateGroupChat(req.Text)
			case "group-invite":
				err = m.InviteToGroupChat(req.Group, req.To)
			default:
				err = fmt.Errorf("unknown operation %q", req.Op)
			}
		}
		reply := map[string]any{"id": req.ID, "result": result}
		if err != nil {
			reply["error"] = err.Error()
		}
		if err = encoder.Encode(reply); err != nil {
			return err
		}
	}
	return scanner.Err()
}
