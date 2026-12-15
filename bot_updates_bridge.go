package main

import "C"

import (
	"encoding/json"
	"errors"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

// Opt-in via bot_updates on messenger_create_with_config. This operation
// never waits for a new event. Clients can cancel their own polling loops.
//
//export messenger_bot_update
func messenger_bot_update(handle C.long, request *C.char) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil || !inst.botUpdates {
		return errorJSON("bot updates are not enabled")
	}
	var req store.BotRequest
	if err := json.Unmarshal([]byte(C.GoString(request)), &req); err != nil {
		return errorJSON("invalid bot update request")
	}
	result, err := inst.m.BotUpdate(req)
	if errors.Is(err, store.ErrBotCursor) {
		return C.CString(`{"error":"update cursor conflict","code":"update_cursor_conflict"}`)
	}
	if err != nil {
		return errorJSON("bot update operation failed")
	}
	data, err := json.Marshal(result)
	if err != nil {
		return errorJSON("invalid stored update")
	}
	return C.CString(string(data))
}
