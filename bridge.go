package main

/*
#include <stdlib.h>
void huginn_notify_event(void *callback);
*/
import "C"
import (
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unsafe"

	"github.com/killbane1232/huginn-messenger/internal/config"
	"github.com/killbane1232/huginn-messenger/internal/messenger"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
)

type instance struct {
	resetEvents        chan chan struct{}
	m                  *messenger.Messenger
	cfg                *config.Config
	events             chan Event
	done               chan struct{}
	eventMu            sync.Mutex
	eventCallback      unsafe.Pointer
	lastReadConnection string
	botUpdates         bool
}

type Event struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

var (
	instances   = make(map[int64]*instance)
	instancesMu sync.Mutex
	nextID      int64 = 1
	// Reticulum has process-wide state. A recreated Flutter engine must finish
	// retiring its old database owner before a new core can acquire that state.
	instanceLifecycleMu sync.RWMutex
)

func getInstance(handle int64) *instance {
	instancesMu.Lock()
	defer instancesMu.Unlock()
	return instances[handle]
}

func storeInstance(inst *instance) int64 {
	instancesMu.Lock()
	defer instancesMu.Unlock()
	id := nextID
	nextID++
	instances[id] = inst
	return id
}

func removeInstance(handle int64) {
	instancesMu.Lock()
	defer instancesMu.Unlock()
	delete(instances, handle)
}

// Legacy entry points retain their ABI; the three reserved arguments are ignored.
// An empty muninnAddr loads saved settings. Returns -4 if none are configured.
//
//export messenger_create
func messenger_create(username, muninnAddr, dbPath, chunkTTL, reserved1, reserved2, reserved3 *C.char) C.long {
	return createMessenger(C.GoString(username), C.GoString(muninnAddr), C.GoString(dbPath), C.GoString(chunkTTL), "", nil, "")
}

//export messenger_create_with_peer_flag
func messenger_create_with_peer_flag(username, muninnAddr, dbPath, chunkTTL, reserved1, reserved2, reserved3, peerFlag *C.char) C.long {
	return createMessenger(C.GoString(username), C.GoString(muninnAddr), C.GoString(dbPath), C.GoString(chunkTTL), C.GoString(peerFlag), nil, "")
}

// messenger_create_with_config receives the full candidate list before startup
// selection or registration. Omitted candidates load the saved SQLite settings.
//
//export messenger_create_with_config
func messenger_create_with_config(jsonConfig, dbPath *C.char) C.long {
	var cfg struct {
		config.Config
		ReplaceExisting bool `json:"replace_existing"`
		BotUpdates      bool `json:"bot_updates"`
	}
	if err := json.Unmarshal([]byte(C.GoString(jsonConfig)), &cfg); err != nil {
		return -3
	}
	// Bot API clients already opt in to an unattended session via bot_updates.
	auto := cfg.BotUpdates
	if cfg.AutoAcceptGroupInvites != nil {
		auto = *cfg.AutoAcceptGroupInvites
	}
	return createMessengerConfigured(cfg.ReplaceExisting, cfg.BotUpdates, auto, cfg.Username, cfg.MuninnAddr, C.GoString(dbPath), cfg.ChunkTTL, cfg.PeerFlag, cfg.MuninnServers, cfg.RNSConfig)
}

func createMessenger(goUser, goMuninn, goDB, goTTL, requestedPeerFlag string, servers []string, rnsConfig string) C.long {
	return createMessengerOwned(false, goUser, goMuninn, goDB, goTTL, requestedPeerFlag, servers, rnsConfig)
}

func createMessengerOwned(replaceExisting bool, goUser, goMuninn, goDB, goTTL, requestedPeerFlag string, servers []string, rnsConfig string) C.long {
	return createMessengerConfigured(replaceExisting, false, false, goUser, goMuninn, goDB, goTTL, requestedPeerFlag, servers, rnsConfig)
}

func createMessengerConfigured(replaceExisting, botUpdates, autoAccept bool, goUser, goMuninn, goDB, goTTL, requestedPeerFlag string, servers []string, rnsConfig string) C.long {
	instanceLifecycleMu.Lock()
	defer instanceLifecycleMu.Unlock()
	if goUser == "" {
		return -1
	}
	if goDB == "" {
		goDB = "huginn.db"
	}

	peerFlag, ok := parsePeerFlag(requestedPeerFlag)
	if !ok {
		return -3
	}

	absDB, err := filepath.Abs(goDB)
	if err == nil {
		goDB = absDB
	}
	candidates := servers
	if goMuninn != "" {
		candidates = append([]string{goMuninn}, servers...)
	}
	if _, err := muninn.NormalizeServers(candidates); err != nil {
		return -4
	}
	if replaceExisting && rnsConfig != "" {
		if err := rnsnet.ValidateConfig(rnsConfig); err != nil {
			log.Printf("messenger_create: %v", err)
			return -2
		}
	}
	if replaceExisting {
		// Opt-in ownership transfer is scoped to this database; another client's
		// database must never be stopped by a Flutter engine restart.
		instancesMu.Lock()
		var previous []int64
		for handle, inst := range instances {
			if inst.cfg.DBPath == goDB {
				previous = append(previous, handle)
			}
		}
		instancesMu.Unlock()
		for _, handle := range previous {
			destroyInstance(handle)
		}
	}

	cfg := &config.Config{
		Username:   goUser,
		MuninnAddr: goMuninn,
		DBPath:     goDB,
		ChunkTTL:   goTTL,
		PeerFlag:   string(peerFlag),
	}

	var mc *muninn.Client
	if cfg.MuninnAddr != "" {
		mc = muninn.NewClient(cfg.MuninnAddr)
	}

	var mOpts []messenger.MessengerOption
	if botUpdates {
		mOpts = append(mOpts, messenger.WithBotUpdates())
	}
	if requestedPeerFlag != "" {
		mOpts = append(mOpts, messenger.WithPeerFlag(peerFlag))
	}
	if servers != nil {
		mOpts = append(mOpts, messenger.WithMuninnServers(servers))
	}
	mOpts = append(mOpts, messenger.WithRNSConfig(rnsConfig), messenger.WithAutoAcceptGroupInvites(autoAccept))
	m, err := messenger.New(cfg.Username, mc, cfg.DBPath, mOpts...)
	if err != nil {
		if errors.Is(err, messenger.ErrMuninnAddressRequired) {
			return -4
		}
		log.Printf("messenger_create: %v", err)
		return -2
	}

	storedCfg := m.Config()
	cfg.RNSConfig = storedCfg.RNSConfig
	cfg.MuninnServers = append([]string(nil), storedCfg.MuninnServers...)
	if storedCfg.Username != "" {
		cfg.Username = storedCfg.Username
	}
	if storedCfg.MuninnAddr != "" {
		cfg.MuninnAddr = storedCfg.MuninnAddr
	}
	if storedCfg.ChunkTTL != "" {
		cfg.ChunkTTL = storedCfg.ChunkTTL
	}
	if storedCfg.PeerFlag != "" && requestedPeerFlag == "" {
		cfg.PeerFlag = storedCfg.PeerFlag
	}
	if storedCfg.PeerID != "" {
		cfg.PeerID = storedCfg.PeerID
	}
	cfg.DBPath = goDB
	// Older clients always supply the factory default on startup, even
	// when reopening an existing profile. SaveConfig handles explicit edits.
	if goTTL != "" && goTTL != config.DefaultChunkTTL {
		cfg.ChunkTTL = goTTL
	}
	if requestedPeerFlag != "" {
		cfg.PeerFlag = string(peerFlag)
	}
	if err := m.SaveConfig(cfg); err != nil {
		log.Printf("save config to db: %v", err)
		m.Shutdown()
		return -2
	}
	log.Printf("config loaded from db, username=%s", cfg.Username)

	inst := &instance{
		resetEvents: make(chan chan struct{}),
		m:           m,
		cfg:         cfg,
		events:      make(chan Event, 100),
		done:        make(chan struct{}),
		botUpdates:  botUpdates,
	}

	go inst.eventLoop()

	return C.long(storeInstance(inst))
}

func parsePeerFlag(value string) (muninn.PeerFlag, bool) {
	if value == "" {
		return muninn.PeerFlagThin, true
	}
	flag := muninn.PeerFlag(value)
	switch flag {
	case muninn.PeerFlagThin, muninn.PeerFlagThick, muninn.PeerFlagVeryThick:
		return flag, true
	default:
		return "", false
	}
}

func (inst *instance) eventLoop() {
	for {
		reset := inst.forwardEvents()
		if reset == nil {
			return
		}
		// The old subscriptions are closed and this is the only producer.
		inst.eventMu.Lock()
		for len(inst.events) > 0 {
			select {
			case <-inst.events:
			default:
			}
		}
		inst.lastReadConnection = ""
		inst.eventMu.Unlock()
		close(reset)
	}
}

func (inst *instance) forwardEvents() chan struct{} {
	peerCh := inst.m.SubscribePeers()
	defer inst.m.UnsubscribePeers(peerCh)
	var msgCh chan messenger.ChatMessage
	var fileReadyCh chan messenger.FileReadyEvent
	if !inst.botUpdates {
		// Bots already persist messages and file completion in their original
		// transactions, independently of these best-effort UI subscriptions.
		msgCh = inst.m.SubscribeMessages()
		fileReadyCh = inst.m.SubscribeFileReady()
		defer inst.m.UnsubscribeMessages(msgCh)
		defer inst.m.UnsubscribeFileReady(fileReadyCh)
	}
	lastConnection := ""
	inst.pushConnectionState(&lastConnection)

	for {
		select {
		case <-inst.m.ConnectionChanges():
			inst.pushConnectionState(&lastConnection)

		case <-peerCh:
			peers := inst.m.GetPeers()
			if peers == nil {
				peers = []muninn.Peer{}
			}
			data, _ := json.Marshal(peerResponses(inst, peers))
			inst.pushEvent("peers", data)

		case msg := <-msgCh:
			data, _ := json.Marshal(msg)
			if msg.IsEdit {
				inst.pushEvent("message_edited", data)
			} else {
				inst.pushEvent("message", data)
			}

		case fileReady := <-fileReadyCh:
			data, _ := json.Marshal(fileReady)
			inst.pushEvent("file_ready", data)

		case reset := <-inst.resetEvents:
			return reset
		case <-inst.done:
			return nil
		}
	}
}

// Retry a changed status if the event queue was full, so the UI cannot remain
// stuck in an old state after a burst of messages. Sampling only reads local
// RNS inbox state without probing the server or blocking the UI on network I/O.
func (inst *instance) pushConnectionState(last *string) {
	state := "connecting"
	if inst.m.IsMuninnConnected() {
		state = "connected"
	}
	if state == *last {
		return
	}
	data, _ := json.Marshal(map[string]string{"state": state})
	if inst.pushEvent("muninn_connection", data) {
		*last = state
	}
}

func (inst *instance) pushEvent(typ string, data json.RawMessage) bool {
	if inst.botUpdates {
		return inst.m.StoreBotSnapshot(typ, data) == nil
	}
	inst.eventMu.Lock()
	defer inst.eventMu.Unlock()
	// Even a full event queue must wake the durable notification drain.
	if inst.eventCallback != nil {
		defer C.huginn_notify_event(inst.eventCallback)
	}
	select {
	case inst.events <- Event{Type: typ, Data: data}:
		return true
	default:
		return false
	}
}

//export messenger_destroy
func messenger_destroy(handle C.long) {
	instanceLifecycleMu.Lock()
	defer instanceLifecycleMu.Unlock()
	destroyInstance(int64(handle))
}

// Caller holds instanceLifecycleMu. Removing first makes stale destroys harmless.
func destroyInstance(handle int64) {
	inst := getInstance(handle)
	if inst == nil {
		return
	}
	removeInstance(handle)
	inst.eventMu.Lock()
	inst.eventCallback = nil
	inst.eventMu.Unlock()
	close(inst.done)
	inst.m.Shutdown()
}

//export messenger_get_me
func messenger_get_me(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	username, key, legacy := inst.m.AccountInfo()
	resp := map[string]string{
		"id":       inst.m.ID,
		"username": username,
		"peer_id":  inst.m.ID,
		"peer_key": key,
	}
	if legacy != "" {
		resp["legacy_peer_id"] = legacy
	}
	data, _ := json.Marshal(resp)
	return C.CString(string(data))
}

type peerWithOnline struct {
	CustomName string `json:"custom_name,omitempty"`
	muninn.Peer
	Online bool `json:"online"`
}

func peersToJSON(inst *instance, peers []muninn.Peer) *C.char {
	if peers == nil {
		return C.CString("[]")
	}
	data, _ := json.Marshal(peerResponses(inst, peers))
	return C.CString(string(data))
}

func peerResponses(inst *instance, peers []muninn.Peer) []peerWithOnline {
	resp := make([]peerWithOnline, len(peers))
	for i, p := range peers {
		resp[i] = peerWithOnline{Peer: p, Online: inst.m.IsPeerOnline(p.ID), CustomName: p.CustomName}
	}
	return resp
}

func errorJSON(msg string) *C.char {
	resp := map[string]string{"error": msg}
	data, _ := json.Marshal(resp)
	return C.CString(string(data))
}

//export messenger_get_peers
func messenger_get_peers(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	return peersToJSON(inst, inst.m.GetPeers())
}

//export messenger_search_peers
func messenger_search_peers(handle C.long, query *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	return peersToJSON(inst, inst.m.SearchPeers(C.GoString(query)))
}

//export messenger_delete_chat
func messenger_delete_chat(handle C.long, chatID *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.DeleteChat(C.GoString(chatID)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_get_hidden_chats
func messenger_get_hidden_chats(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	ids, err := inst.m.GetHiddenChatIDs()
	if err != nil {
		return errorJSON(err.Error())
	}
	data, _ := json.Marshal(ids)
	return C.CString(string(data))
}

//export messenger_get_messages
func messenger_get_messages(handle C.long, peerID *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	return historyJSON(inst.m.ReadMessages(C.GoString(peerID)))
}

//export messenger_get_messages_paginated
func messenger_get_messages_paginated(handle C.long, peerID *C.char, limit, offset C.int) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	return historyJSON(inst.m.ReadMessagesDesc(C.GoString(peerID), int(limit), int(offset)))
}

// Success means the message was committed locally, including a failed send
// when the recipient cannot be resolved.
// Validation, attachment and database errors are returned before acceptance.
//
//export messenger_send_message
func messenger_send_message(handle C.long, to, text *C.char, ttl C.int) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	ttlSeconds := int(ttl)
	if ttlSeconds <= 0 {
		ttlSeconds = config.ChunkTTLSeconds(inst.m.Config().ChunkTTL)
	}
	msg, err := inst.m.SendMessageResult(C.GoString(to), C.GoString(text), nil, ttlSeconds, nil)
	if err != nil {
		return errorJSON(err.Error())
	}
	return messageResultJSON(msg)
}

//export messenger_send_message_json
func messenger_send_message_json(handle C.long, request *C.char) *C.char {
	// Dart can be preparing files on a worker isolate during a profile switch.
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var req struct {
		ChatID string   `json:"chat_id"`
		Text   string   `json:"text"`
		Files  []string `json:"files"`
		TTL    int      `json:"ttl_seconds"`
		messenger.MessageOptions
	}
	if err := json.Unmarshal([]byte(C.GoString(request)), &req); err != nil {
		return errorJSON("invalid message JSON")
	}
	if req.ChatID == "" || (req.Text == "" && len(req.Files) == 0) || req.TTL < 0 {
		return errorJSON("invalid message")
	}
	if req.TTL == 0 {
		req.TTL = config.ChunkTTLSeconds(inst.m.Config().ChunkTTL)
	}
	msg, err := inst.m.SendMessageWithOptions(req.ChatID, req.Text, req.Files, req.TTL, req.MessageOptions)
	if err != nil {
		return errorJSON(err.Error())
	}
	return messageResultJSON(msg)
}

func messageResultJSON(msg *messenger.ChatMessage) *C.char {
	result := map[string]any{"status": "ok", "message_id": msg.MsgID, "message": msg}
	if msg.SendError != "" {
		result["status"] = "failed"
		result["send_error"] = msg.SendError
	}
	data, _ := json.Marshal(result)
	return C.CString(string(data))
}

//export messenger_edit_message
func messenger_edit_message(handle C.long, request *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var req messenger.EditMessageRequest
	if err := json.Unmarshal([]byte(C.GoString(request)), &req); err != nil {
		return errorJSON("invalid edit JSON")
	}
	msg, err := inst.m.EditMessage(req)
	if err != nil {
		return errorJSON(err.Error())
	}
	return messageResultJSON(msg)
}

//export messenger_send_callback_json
func messenger_send_callback_json(handle C.long, request *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var req messenger.CallbackRequest
	if err := json.Unmarshal([]byte(C.GoString(request)), &req); err != nil {
		return errorJSON("invalid callback JSON")
	}
	if err := inst.m.SendCallbackRequest(req, config.ChunkTTLSeconds(inst.m.Config().ChunkTTL)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_send_callback
func messenger_send_callback(handle C.long, messageID *C.char, row, column C.int) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.SendCallback(C.GoString(messageID), int(row), int(column), config.ChunkTTLSeconds(inst.m.Config().ChunkTTL)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

// Resolved recipients include durable storage of encrypted attachments.
// Otherwise, the failed message retains local attachment paths for manual retry.
//
//export messenger_send_file
func messenger_send_file(handle C.long, to, text, filePath *C.char, ttl C.int) *C.char {
	// Dart can be preparing files on a worker isolate during a profile switch.
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	ttlSeconds := int(ttl)
	if ttlSeconds <= 0 {
		ttlSeconds = config.ChunkTTLSeconds(inst.m.Config().ChunkTTL)
	}
	msg, err := inst.m.SendMessageResult(C.GoString(to), C.GoString(text), []string{C.GoString(filePath)}, ttlSeconds, nil)
	if err != nil {
		return errorJSON(err.Error())
	}
	return messageResultJSON(msg)
}

//export messenger_retry_message
func messenger_retry_message(handle C.long, msgID *C.char) *C.char {
	// Dart can be preparing files on a worker isolate during a profile switch.
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	msg, err := inst.m.RetryMessage(C.GoString(msgID))
	if err != nil {
		return errorJSON(err.Error())
	}
	data, _ := json.Marshal(map[string]any{"status": "ok", "message": msg})
	return C.CString(string(data))
}

//export messenger_delete_failed_message
func messenger_delete_failed_message(handle C.long, msgID *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.DeleteFailedMessage(C.GoString(msgID)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_get_config
func messenger_get_config(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	cfg := inst.m.Config()
	resp := map[string]interface{}{
		"rns_config":     cfg.RNSConfig,
		"muninn_servers": cfg.MuninnServers,
		"username":       cfg.Username,
		"peer_id":        cfg.PeerID,
		"muninn":         cfg.MuninnAddr,
		"chunk_ttl":      cfg.ChunkTTL,
		"db_path":        cfg.DBPath,
	}
	data, _ := json.Marshal(resp)
	return C.CString(string(data))
}

//export messenger_save_config
func messenger_save_config(handle C.long, jsonConfig *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var req struct {
		RNSConfig     *string   `json:"rns_config"`
		Username      string    `json:"username"`
		Muninn        string    `json:"muninn"`
		MuninnServers *[]string `json:"muninn_servers"`
		ChunkTTL      string    `json:"chunk_ttl"`
	}
	if err := json.Unmarshal([]byte(C.GoString(jsonConfig)), &req); err != nil {
		return errorJSON("bad request: " + err.Error())
	}
	cfg := inst.m.Config()
	if req.RNSConfig != nil {
		cfg.RNSConfig = *req.RNSConfig
	}
	if req.MuninnServers != nil {
		cfg.MuninnServers = append([]string(nil), (*req.MuninnServers)...)
	}
	if req.Username != "" {
		cfg.Username = req.Username
	}
	if req.Muninn != "" {
		cfg.MuninnAddr = req.Muninn
	}
	if req.ChunkTTL != "" {
		cfg.ChunkTTL = req.ChunkTTL
	}
	if err := inst.m.SaveConfig(cfg); err != nil {
		return errorJSON("failed to save: " + err.Error())
	}
	return okJSON()
}

// readEvent repairs a dropped state event once the bounded queue is drained.
// The inbox loop publishes changes, so no periodic sampling is needed.
func (inst *instance) readEvent() (Event, bool) {
	inst.eventMu.Lock()
	defer inst.eventMu.Unlock()
	select {
	case evt := <-inst.events:
		if evt.Type == "muninn_connection" {
			var data struct {
				State string `json:"state"`
			}
			if json.Unmarshal(evt.Data, &data) == nil {
				inst.lastReadConnection = data.State
			}
		}
		return evt, true
	default:
		state := "connecting"
		if inst.m.IsMuninnConnected() {
			state = "connected"
		}
		if state != inst.lastReadConnection {
			inst.lastReadConnection = state
			data, _ := json.Marshal(map[string]string{"state": state})
			return Event{Type: "muninn_connection", Data: data}, true
		}
		return Event{}, false
	}
}

//export messenger_get_event
func messenger_get_event(handle C.long, timeoutMs C.int) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return C.CString("")
	}
	encode := func(evt Event) *C.char { data, _ := json.Marshal(evt); return C.CString(string(data)) }
	if evt, ok := inst.readEvent(); ok {
		return encode(evt)
	}
	if timeoutMs <= 0 {
		return C.CString("")
	}
	timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
	defer timer.Stop()
	select {
	case evt := <-inst.events:
		if evt.Type == "muninn_connection" {
			var data struct {
				State string `json:"state"`
			}
			json.Unmarshal(evt.Data, &data)
			inst.eventMu.Lock()
			inst.lastReadConnection = data.State
			inst.eventMu.Unlock()
		}
		return encode(evt)
	case <-timer.C:
		return C.CString("")
	case <-inst.done:
		return C.CString("")
	}
}

//export messenger_create_group
func messenger_create_group(handle C.long, name *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	gc, err := inst.m.CreateGroupChat(C.GoString(name))
	if err != nil {
		return errorJSON(err.Error())
	}
	data, _ := json.Marshal(groupSummary(*gc))
	return C.CString(string(data))
}

//export messenger_get_groups
func messenger_get_groups(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	groups, err := inst.m.GetGroupChats()
	if err != nil {
		return errorJSON(err.Error())
	}
	if groups == nil {
		return C.CString("[]")
	}
	data, _ := json.Marshal(groupSummaries(groups))
	return C.CString(string(data))
}

//export messenger_get_group_invitations
func messenger_get_group_invitations(handle C.long) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid_request")
	}
	return historyJSON(inst.m.GetGroupInvitations())
}

//export messenger_respond_group_invitation
func messenger_respond_group_invitation(handle C.long, messageID *C.char, accept C.int) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil || messageID == nil || (accept != 0 && accept != 1) {
		return errorJSON("invalid_request")
	}
	return historyJSON(inst.m.RespondGroupInvitation(C.GoString(messageID), accept == 1))
}

//export messenger_invite_to_group
func messenger_invite_to_group(handle C.long, groupUID, userID *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	id, err := inst.m.InviteToGroupChatResult(C.GoString(groupUID), C.GoString(userID))
	data, _ := json.Marshal(inviteReply(id, err))
	return C.CString(string(data))
}

//export messenger_mark_read
func messenger_mark_read(handle C.long, msgID *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.MarkMessageRead(C.GoString(msgID)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_generate_relogin_signature
func messenger_generate_relogin_signature(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	sig, err := inst.m.GenerateReloginSignature()
	if err != nil {
		return errorJSON(err.Error())
	}
	resp := map[string]string{"signature": sig}
	data, _ := json.Marshal(resp)
	return C.CString(string(data))
}

//export messenger_apply_relogin_signature
func messenger_apply_relogin_signature(handle C.long, signature *C.char) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.ApplyReloginSignature(C.GoString(signature)); err != nil {
		return errorJSON(err.Error())
	}
	if inst.resetEvents != nil {
		reset := make(chan struct{})
		select {
		case inst.resetEvents <- reset:
			<-reset
		case <-inst.done:
			return errorJSON("instance closed")
		}
	}
	return okJSON()
}

//export messenger_get_file_downloads
func messenger_get_file_downloads(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	downloads, err := inst.m.GetFileDownloads()
	if err != nil {
		return errorJSON(err.Error())
	}
	data, _ := json.Marshal(downloads)
	return C.CString(string(data))
}

//export messenger_cancel_file_download
func messenger_cancel_file_download(handle C.long, fileID *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.CancelFileDownload(C.GoString(fileID)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_retry_file_download
func messenger_retry_file_download(handle C.long, fileID *C.char) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.RetryFileDownload(C.GoString(fileID)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_set_downloads_dir
func messenger_set_downloads_dir(handle C.long, dir *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	goDir := C.GoString(dir)
	if goDir == "" {
		return errorJSON("empty path")
	}
	if err := os.MkdirAll(goDir, 0755); err != nil {
		return errorJSON("mkdir: " + err.Error())
	}
	inst.m.SetDownloadsDir(goDir)
	return okJSON()
}

//export messenger_get_downloads_dir
func messenger_get_downloads_dir(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return C.CString("")
	}
	return C.CString(inst.m.DownloadsDir())
}

//export messenger_get_file_path
func messenger_get_file_path(handle C.long, fileID *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return C.CString("")
	}
	return C.CString(inst.m.DownloadedFilePath(C.GoString(fileID)))
}

//export messenger_is_peer_online
func messenger_is_peer_online(handle C.long, peerID *C.char) C.int {
	inst := getInstance(int64(handle))
	if inst == nil {
		return 0
	}
	if inst.m.IsPeerOnline(C.GoString(peerID)) {
		return 1
	}
	return 0
}

//export messenger_free_string
func messenger_free_string(s *C.char) {
	C.free(unsafe.Pointer(s))
}

func okJSON() *C.char {
	return C.CString(`{"status":"ok"}`)
}

//export messenger_get_personal_file_storage
func messenger_get_personal_file_storage(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	items, err := inst.m.GetPersonalFileStorage()
	if err != nil {
		return errorJSON(err.Error())
	}
	data, _ := json.Marshal(items)
	return C.CString(string(data))
}

//export messenger_clear_personal_file_chunks
func messenger_clear_personal_file_chunks(handle C.long, selection *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var ids []string
	if err := json.Unmarshal([]byte(C.GoString(selection)), &ids); err != nil {
		return errorJSON("invalid file selection")
	}
	if err := inst.m.ClearPersonalFileChunks(ids); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_delete_personal_downloads
func messenger_delete_personal_downloads(handle C.long, selection *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	var ids []string
	if err := json.Unmarshal([]byte(C.GoString(selection)), &ids); err != nil {
		return errorJSON("invalid file selection")
	}
	if err := inst.m.DeletePersonalDownloads(ids); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_set_event_callback
func messenger_set_event_callback(handle C.long, callback unsafe.Pointer) {
	inst := getInstance(int64(handle))
	if inst == nil {
		return
	}
	inst.eventMu.Lock()
	defer inst.eventMu.Unlock()
	inst.eventCallback = callback
	if callback != nil {
		C.huginn_notify_event(callback)
	}
}

//export messenger_wake_connections
func messenger_wake_connections(handle C.long) {
	if inst := getInstance(int64(handle)); inst != nil {
		inst.m.WakeConnections()
	}
}

//export messenger_pending_notifications
func messenger_pending_notifications(handle C.long) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	rows, err := inst.m.PendingNotifications()
	if err != nil {
		return errorJSON(err.Error())
	}
	items := make([]json.RawMessage, 0, len(rows))
	for _, row := range rows {
		items = append(items, json.RawMessage(row))
	}
	data, _ := json.Marshal(items)
	return C.CString(string(data))
}

//export messenger_ack_notification
func messenger_ack_notification(handle C.long, id *C.char) *C.char {
	instanceLifecycleMu.RLock()
	defer instanceLifecycleMu.RUnlock()
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.AckNotification(C.GoString(id)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}

//export messenger_set_peer_name
func messenger_set_peer_name(handle C.long, peerKey, name *C.char) *C.char {
	inst := getInstance(int64(handle))
	if inst == nil {
		return errorJSON("invalid handle")
	}
	if err := inst.m.SetPeerName(C.GoString(peerKey), C.GoString(name)); err != nil {
		return errorJSON(err.Error())
	}
	return okJSON()
}
