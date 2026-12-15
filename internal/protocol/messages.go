// Package protocol defines the version 1 Huginn peer messages.
package protocol

import (
	"encoding/json"
	"time"
)

const Path = "/huginn/v1"

type ChatMessage struct {
	RecipientKey string    `json:"recipient_key,omitempty"`
	From         string    `json:"from"`
	Text         string    `json:"text"`
	Timestamp    time.Time `json:"timestamp,omitempty"`
	MsgID        string    `json:"msg_id,omitempty"`
}

type ChunkStoreRequest struct {
	FileID      string `json:"file_id"`
	ChunkIndex  int    `json:"chunk_index"`
	Data        []byte `json:"data"`
	SenderID    string `json:"sender_id,omitempty"`
	RecipientID string `json:"recipient_id,omitempty"`
	Hash        string `json:"hash,omitempty"`
	Signature   string `json:"signature,omitempty"`
	TTLSeconds  int    `json:"ttl_seconds,omitempty"`
}

type ChunkStoreBatchRequest struct {
	RequestID string              `json:"request_id,omitempty"`
	Chunks    []ChunkStoreRequest `json:"chunks"`
}

type ChunkStoreAck struct {
	RequestID string `json:"request_id"`
	Error     string `json:"error,omitempty"`
}

type ChunkGetRequest struct {
	FileID     string `json:"file_id"`
	ChunkIndex int    `json:"chunk_index"`
}

type ReloginRequest struct {
	Signature string `json:"signature"`
}

type ReloginResponse struct {
	KeysData   string `json:"keys_data,omitempty"`
	TransferID string `json:"transfer_id,omitempty"`
	ChunkCount int    `json:"chunk_count,omitempty"`
	SHA256     string `json:"sha256,omitempty"`
	Error      string `json:"error,omitempty"`
}

type ReloginChunk struct {
	TransferID string `json:"transfer_id"`
	Index      int    `json:"index"`
	Data       []byte `json:"data"`
}

type StateSyncRequest struct {
	RequestID string `json:"request_id,omitempty"`
}

type StateSyncManifest struct {
	RequestID  string `json:"request_id,omitempty"`
	TransferID string `json:"transfer_id,omitempty"`
	Checkpoint int64  `json:"checkpoint,omitempty"`
	ChunkCount int    `json:"chunk_count,omitempty"`
	SHA256     string `json:"sha256,omitempty"`
	Error      string `json:"error,omitempty"`
}

type StateSyncChunk struct {
	TransferID string `json:"transfer_id"`
	Index      int    `json:"index"`
	Data       []byte `json:"data"`
}

type StateSyncAck struct {
	TransferID string `json:"transfer_id"`
	Checkpoint int64  `json:"checkpoint"`
	Error      string `json:"error,omitempty"`
}

type Envelope struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

const (
	MsgTypeChat              = "chat"
	MsgTypeChunkStore        = "chunk_store"
	MsgTypeChunkStoreBatch   = "chunk_store_batch"
	MsgTypeChunkStoreAck     = "chunk_store_ack"
	MsgTypeChunkGet          = "chunk_get"
	MsgTypeChunkData         = "chunk_data"
	MsgTypeReloginRequest    = "relogin_request"
	MsgTypeReloginResponse   = "relogin_response"
	MsgTypeReloginChunk      = "relogin_chunk"
	MsgTypeStateSyncRequest  = "state_sync_request"
	MsgTypeStateSyncManifest = "state_sync_manifest"
	MsgTypeStateSyncChunk    = "state_sync_chunk"
	MsgTypeStateSyncAck      = "state_sync_ack"
)
