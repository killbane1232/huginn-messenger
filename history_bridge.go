package main

import "C"
import (
	"encoding/json"
	"errors"

	"github.com/killbane1232/huginn-messenger/internal/messenger"
)

func historyJSON(data any, err error) *C.char {
	if errors.Is(err, messenger.ErrInvalidHistoryCursor) {
		return historyJSON(map[string]string{"error": err.Error(), "code": "invalid_cursor"}, nil)
	}
	if err != nil {
		return errorJSON(err.Error())
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return errorJSON("cannot encode history")
	}
	return C.CString(string(raw))
}

//export messenger_get_history_page
func messenger_get_history_page(handle C.long, request *C.char) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var req struct {
		ChatID string `json:"chat_id"`
		Limit  int    `json:"limit"`
		Before string `json:"before"`
	}
	if json.Unmarshal([]byte(C.GoString(request)), &req) != nil {
		return errorJSON("invalid history request")
	}
	return historyJSON(inst.m.ReadHistoryPage(req.ChatID, req.Limit, req.Before))
}

//export messenger_get_chat_previews
func messenger_get_chat_previews(handle C.long, request *C.char) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var req struct {
		ChatIDs []string `json:"chat_ids"`
	}
	if json.Unmarshal([]byte(C.GoString(request)), &req) != nil || req.ChatIDs == nil {
		return errorJSON("invalid preview request")
	}
	previews, err := inst.m.ReadPreviews(req.ChatIDs)
	return historyJSON(map[string]map[string]messenger.ChatMessage{"previews": previews}, err)
}

//export messenger_ack_notifications
func messenger_ack_notifications(handle C.long, request *C.char) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var req struct {
		IDs []string `json:"message_ids"`
	}
	if json.Unmarshal([]byte(C.GoString(request)), &req) != nil || req.IDs == nil {
		return errorJSON("invalid notification batch")
	}
	if err := inst.m.AckNotifications(req.IDs); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}
