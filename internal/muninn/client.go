package muninn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
)

var ErrPeerNotFound = errors.New("peer not found")

type PeerFlag string

const (
	PeerFlagThin      PeerFlag = "thin"
	PeerFlagThick     PeerFlag = "thick"
	PeerFlagVeryThick PeerFlag = "very_thick"
)

type Client struct {
	endpointMu     sync.RWMutex
	selectionMu    sync.Mutex
	registrationMu sync.Mutex
	probeMu        sync.Mutex
	servers        []string
	measurements   map[string]*serverMeasurement
	registrations  map[string]RegisterRequest
	lastSelection  time.Time
	lastSwitch     time.Time
	baseURL        string
	httpClient     *http.Client
}

func (c *Client) BaseURL() string {
	c.endpointMu.RLock()
	defer c.endpointMu.RUnlock()
	return c.baseURL
}

func NewClient(baseURL string) *Client {
	if canonical, err := canonicalServer(baseURL); err == nil {
		baseURL = canonical
	}
	c := &Client{
		servers:       []string{baseURL},
		measurements:  map[string]*serverMeasurement{baseURL: {}},
		registrations: map[string]RegisterRequest{},
		baseURL:       baseURL,
	}
	// A client cannot dial before the RNS network has been initialized.
	c.UseRNS(nil)
	return c
}

type Peer struct {
	// CustomName is private UI metadata and must never enter directory/wire JSON.
	CustomName    string    `json:"-"`
	ID            string    `json:"id"`
	IDS           []string  `json:"IDS"`
	Login         string    `json:"login"`
	EncryptionKey string    `json:"encryption_key,omitempty"`
	SignatureKey  string    `json:"signature_key,omitempty"`
	LastSeen      time.Time `json:"last_seen"`
	TTLSeconds    int       `json:"ttl_seconds"`
	PeerFlag      PeerFlag  `json:"peer_flag,omitempty"`
	IsFake        bool      `json:"is_fake,omitempty"`
}

func (p Peer) Key() string {
	login := p.DisplayLogin()
	if p.IsFake && p.ID != "" {
		login = p.ID
	}
	if p.SignatureKey == "" {
		return login
	}
	return login + ":" + p.SignatureKey
}

func (p Peer) DisplayLogin() string {
	login := strings.TrimSpace(p.Login)
	if p.SignatureKey != "" {
		login = strings.TrimSuffix(login, ":"+p.SignatureKey)
	}
	if separator := strings.IndexByte(login, ':'); separator > 0 {
		return login[:separator]
	}
	return login
}

type RegisterRequest struct {
	RNSBinding    string   `json:"rns_binding,omitempty"`
	MuninnServers []string `json:"muninn_servers,omitempty"`
	ID            string   `json:"id"`
	Login         string   `json:"login"`
	EncryptionKey string   `json:"encryption_key,omitempty"`
	SignatureKey  string   `json:"signature_key,omitempty"`
	TTLSeconds    int      `json:"ttl_seconds,omitempty"`
	PeerFlag      PeerFlag `json:"peer_flag,omitempty"`
	Fake          *bool    `json:"fake,omitempty"`
}

type RegisterChunkRequest struct {
	SenderID    string `json:"sender_id"`
	RecipientID string `json:"recipient_id"`
	Hash        string `json:"hash"`
	Signature   string `json:"signature"`
	PeerID      string `json:"peer_id"`
	Persist     bool   `json:"persist"`
	TTL         int    `json:"ttl,omitempty"`
}

type RegisterChunkBatchEntry struct {
	ChunkIndex  int    `json:"chunk_index"`
	SenderID    string `json:"sender_id"`
	RecipientID string `json:"recipient_id"`
	Hash        string `json:"hash"`
	Signature   string `json:"signature"`
	PeerID      string `json:"peer_id"`
	Persist     bool   `json:"persist"`
	TTL         int    `json:"ttl,omitempty"`
}

type RegisterChunkBatchRequest struct {
	Chunks []RegisterChunkBatchEntry `json:"chunks"`
}

type ChunkReportRequest struct {
	ReporterID string `json:"reporter_id"`
	FileID     string `json:"file_id"`
	ChunkIndex int    `json:"chunk_index"`
	Hash       string `json:"hash"`
	Signature  string `json:"signature"`
}

type ChunkRecord struct {
	FileID      string `json:"file_id"`
	ChunkIndex  int    `json:"chunk_index"`
	SenderID    string `json:"sender_id"`
	RecipientID string `json:"recipient_id"`
	Hash        string `json:"hash"`
	PeerID      string `json:"peer_id"`
	Persist     bool   `json:"persist"`
	Confirmed   bool   `json:"confirmed"`
	Readed      bool   `json:"readed,omitempty"`
	CreatedAt   int64  `json:"created_at"`
	UpdatedAt   int64  `json:"updated_at"`
	TTL         int    `json:"ttl"`
}

type ReadChunkRequest struct {
	RecipientID string `json:"recipient_id"`
	FileID      string `json:"file_id"`
	Signature   string `json:"signature"`
}

type ChunkReportResult struct {
	Valid        bool   `json:"valid"`
	ExpectedHash string `json:"expected_hash"`
	ReportedHash string `json:"reported_hash"`
	Delta        int    `json:"delta"`
	Peer         Peer   `json:"peer"`
}

type ConfirmChunkRequest struct {
	RecipientID string `json:"recipient_id"`
	FileID      string `json:"file_id"`
	ChunkIndex  int    `json:"chunk_index"`
	Hash        string `json:"hash"`
	Signature   string `json:"signature"`
}

type ConfirmChunkBatchEntry struct {
	FileID     string `json:"file_id"`
	ChunkIndex int    `json:"chunk_index"`
	Hash       string `json:"hash"`
	Signature  string `json:"signature"`
}

type ConfirmChunkBatchRequest struct {
	RecipientID string                   `json:"recipient_id"`
	Chunks      []ConfirmChunkBatchEntry `json:"chunks"`
}

type ConfirmChunkResult struct {
	Valid         bool   `json:"valid"`
	ExpectedHash  string `json:"expected_hash"`
	ConfirmedHash string `json:"confirmed_hash"`
	Delta         int    `json:"delta"`
	Peer          Peer   `json:"peer"`
}

func (c *Client) Register(ctx context.Context, req *RegisterRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/peers", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("register failed (status %d): %s", resp.StatusCode, string(b))
	}
	c.rememberRegistration(req)
	return nil
}

func (c *Client) List(ctx context.Context) ([]Peer, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/peers", nil)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("list failed (status %d): %s", resp.StatusCode, string(b))
	}
	var peers []Peer
	if err := json.NewDecoder(resp.Body).Decode(&peers); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return peers, nil
}

func (c *Client) Get(ctx context.Context, id string) (*Peer, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/peers/"+id, nil)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("get failed (status %d): %s", resp.StatusCode, string(b))
	}
	var peer Peer
	if err := json.NewDecoder(resp.Body).Decode(&peer); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return &peer, nil
}

func (c *Client) GetBestPeers(ctx context.Context, n int) ([]Peer, error) {
	url := fmt.Sprintf("/api/v1/peers/best?n=%d", n)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("best peers failed (status %d): %s", resp.StatusCode, string(b))
	}
	var peers []Peer
	if err := json.NewDecoder(resp.Body).Decode(&peers); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return peers, nil
}

func (c *Client) GetBestThickPeers(ctx context.Context, n int) ([]Peer, error) {
	url := fmt.Sprintf("/api/v1/peers/best/thick?n=%d", n)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("best thick peers failed (status %d): %s", resp.StatusCode, string(b))
	}
	var peers []Peer
	if err := json.NewDecoder(resp.Body).Decode(&peers); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return peers, nil
}

func (c *Client) Heartbeat(ctx context.Context, id string, ttlSeconds int) error {
	body, _ := json.Marshal(map[string]int{"ttl_seconds": ttlSeconds})
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/peers/"+id+"/heartbeat", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode == http.StatusNotFound {
			return fmt.Errorf("heartbeat failed (status %d): %w: %s", resp.StatusCode, ErrPeerNotFound, string(b))
		}
		return fmt.Errorf("heartbeat failed (status %d): %s", resp.StatusCode, string(b))
	}
	if ttlSeconds > 0 {
		c.registrationMu.Lock()
		if saved, ok := c.registrations[id]; ok {
			saved.TTLSeconds = ttlSeconds
			c.registrations[id] = saved
		}
		c.registrationMu.Unlock()
	}
	return nil
}

func (c *Client) Delete(ctx context.Context, id string) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, "/api/v1/peers/"+id, nil)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("delete failed (status %d): %s", resp.StatusCode, string(b))
	}
	c.registrationMu.Lock()
	delete(c.registrations, id)
	c.registrationMu.Unlock()
	return nil
}

func (c *Client) RegisterChunks(ctx context.Context, fileID string, req RegisterChunkBatchRequest) error {
	// Each page is an ordinary signed batch, also understood by older nodes.
	// Bound work per RPC, then check the encoded size for long user keys.
	for len(req.Chunks) > 1024 {
		if err := c.RegisterChunks(ctx, fileID, RegisterChunkBatchRequest{Chunks: req.Chunks[:1024]}); err != nil {
			return err
		}
		req.Chunks = req.Chunks[1024:]
	}
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	if len(body) > rnsnet.MaxPayload/2 && len(req.Chunks) > 1 {
		mid := len(req.Chunks) / 2
		if err := c.RegisterChunks(ctx, fileID, RegisterChunkBatchRequest{Chunks: req.Chunks[:mid]}); err != nil {
			return err
		}
		return c.RegisterChunks(ctx, fileID, RegisterChunkBatchRequest{Chunks: req.Chunks[mid:]})
	}
	url := fmt.Sprintf("/api/v1/files/%s/chunks", fileID)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("register chunks failed (status %d): %s", resp.StatusCode, string(b))
	}
	return nil
}

func (c *Client) RegisterChunk(ctx context.Context, fileID string, chunkIndex int, req RegisterChunkRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	url := fmt.Sprintf("/api/v1/files/%s/chunks/%d", fileID, chunkIndex)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("register chunk failed (status %d): %s", resp.StatusCode, string(b))
	}
	return nil
}

func (c *Client) ReportChunk(ctx context.Context, sourcePeerID string, req ChunkReportRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	url := fmt.Sprintf("/api/v1/peers/%s/chunk-reports", url.PathEscape(sourcePeerID))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("report chunk failed (status %d): %s", resp.StatusCode, string(b))
	}
	return nil
}

func (c *Client) GetChunksByRecipient(ctx context.Context, recipientID string, dateFrom int64) ([]ChunkRecord, error) {
	endpoint := fmt.Sprintf("/api/v1/recipient/chunks?date_from=%d&recipient_id=%s&offset=", dateFrom, url.QueryEscape(recipientID))
	return c.getChunks(ctx, endpoint)
}

func (c *Client) GetChunksByFileID(ctx context.Context, fileID string) ([]ChunkRecord, error) {
	return c.getChunks(ctx, "/api/v1/files/"+url.PathEscape(fileID)+"/chunks?offset=")
}

// Servers without paging ignore offset and return the entire array once.
// Never advance an inbox cursor using a partial or mixed manifest.
func (c *Client) getChunks(ctx context.Context, endpoint string) ([]ChunkRecord, error) {
	var records []ChunkRecord
	var version string
	for {
		page, header, err := c.getChunkPage(ctx, endpoint+strconv.Itoa(len(records)))
		if err != nil {
			return nil, err
		}
		if len(records) > 0 && version != header.Get("ETag") {
			return nil, fmt.Errorf("chunk list changed during paging")
		}
		version = header.Get("ETag")
		records = append(records, page...)
		next := header.Get("X-Muninn-Next-Offset")
		if next == "" {
			return records, nil
		}
		if version == "" || len(page) == 0 || next != strconv.Itoa(len(records)) {
			return nil, fmt.Errorf("invalid chunk list continuation")
		}
	}
}

func (c *Client) getChunkPage(ctx context.Context, endpoint string) ([]ChunkRecord, http.Header, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, nil, fmt.Errorf("get chunks failed (status %d): %s", resp.StatusCode, string(b))
	}
	var records []ChunkRecord
	if err := json.NewDecoder(resp.Body).Decode(&records); err != nil {
		return nil, nil, fmt.Errorf("decode: %w", err)
	}
	return records, resp.Header, nil
}

func (c *Client) DeleteChunksByRecipient(ctx context.Context, recipientID string, fileID string) error {
	url := fmt.Sprintf("/api/v1/recipient/%s/chunks/%s", url.PathEscape(recipientID), url.PathEscape(fileID))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("delete chunks failed (status %d)", resp.StatusCode)
	}
	return nil
}

func (c *Client) ReadChunk(ctx context.Context, req ReadChunkRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	url := "/api/v1/chunks/read"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("read chunk failed (status %d): %s", resp.StatusCode, string(b))
	}
	return nil
}

func (c *Client) GetByKey(ctx context.Context, login, signature string) (*Peer, error) {
	endpoint := fmt.Sprintf("/api/v1/keys/%s?signature=%s", url.PathEscape(login), url.QueryEscape(signature))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("get by key failed (status %d): %s", resp.StatusCode, string(b))
	}
	var peers []Peer
	if err := json.NewDecoder(resp.Body).Decode(&peers); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return &peers[0], nil
}

func (c *Client) GetAllByKey(ctx context.Context, login, signature string) ([]Peer, error) {
	endpoint := fmt.Sprintf("/api/v1/keys/%s?signature=%s", url.PathEscape(login), url.QueryEscape(signature))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("get by key failed (status %d): %s", resp.StatusCode, string(b))
	}
	var peers []Peer
	if err := json.NewDecoder(resp.Body).Decode(&peers); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return peers, nil
}

func (c *Client) ConfirmChunk(ctx context.Context, req ConfirmChunkRequest) (*ConfirmChunkResult, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/chunks/confirm", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("confirm chunk failed (status %d): %s", resp.StatusCode, string(b))
	}
	var result ConfirmChunkResult
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return &result, nil
}

func (c *Client) ConfirmChunkBatch(ctx context.Context, req ConfirmChunkBatchRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/chunks/confirm-batch", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("confirm chunk batch failed (status %d): %s", resp.StatusCode, string(b))
	}
	return nil
}
