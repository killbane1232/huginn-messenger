package messenger

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/config"
	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
	"github.com/killbane1232/huginn-messenger/internal/store"
	"github.com/killbane1232/huginn-messenger/internal/transport"
)

type ChatMessage struct {
	GroupInvitation *store.GroupInvitation `json:"group_invitation,omitempty"`

	DeliveryStatus    string     `json:"delivery_status,omitempty"`
	DeliveryUpdatedAt int64      `json:"delivery_updated_at,omitempty"`
	AuthorKey         string     `json:"author_key,omitempty"`
	Revision          int64      `json:"revision,omitempty"`
	RevisionID        string     `json:"revision_id,omitempty"`
	EditedAt          *time.Time `json:"edited_at,omitempty"`
	IsEdit            bool       `json:"-"`

	ReplyMarkup     *InlineKeyboardMarkup `json:"reply_markup,omitempty"`
	ReplyParameters *ReplyParameters      `json:"reply_parameters,omitempty"`
	CallbackQuery   *CallbackQuery        `json:"callback_query,omitempty"`
	Hidden          bool                  `json:"hidden,omitempty"` // Local visibility, never sent on the wire.

	From       string     `json:"from"`
	ChatID     string     `json:"chat_id,omitempty"`
	Text       string     `json:"text"`
	Timestamp  time.Time  `json:"timestamp"`
	MsgID      string     `json:"msg_id,omitempty"`
	Files      []FileMeta `json:"files,omitempty"`
	SendError  string     `json:"send_error,omitempty"`
	TTLSeconds int        `json:"ttl_seconds,omitempty"`
}

type FileMeta struct {
	FileID        string `json:"file_id"`
	FileHash      string `json:"file_hash"`
	DecryptionKey string `json:"decryption_key"`
	TotalChunks   int    `json:"total_chunks"`
	Filename      string `json:"filename,omitempty"`
	FilePath      string `json:"file_path,omitempty"`
	SourcePeerID  string `json:"source_peer_id,omitempty"`
}

type pendingFileDownload struct {
	fileMeta        FileMeta
	senderID        string
	preferredPeerID string
}

type FileReadyEvent struct {
	FileID   string `json:"file_id"`
	FilePath string `json:"file_path"`
	Filename string `json:"filename"`
	SenderID string `json:"sender_id"`
}

type MessagePayload struct {
	Revision        int64                 `json:"revision,omitempty"`
	RevisionID      string                `json:"revision_id,omitempty"`
	EditedAt        *time.Time            `json:"edited_at,omitempty"`
	Edit            *store.MessageEdit    `json:"edit,omitempty"`
	ReplyMarkup     *InlineKeyboardMarkup `json:"reply_markup,omitempty"`
	ReplyParameters *ReplyParameters      `json:"reply_parameters,omitempty"`
	CallbackQuery   *CallbackQuery        `json:"callback_query,omitempty"`

	Text      string     `json:"text"`
	Timestamp time.Time  `json:"timestamp"`
	Files     []FileMeta `json:"files,omitempty"`
}

type MessengerOption func(*messengerOpts)

const (
	peerHeartbeatInterval = 15 * time.Second
	peerTTLSeconds        = 120
	groupPeerTTLSeconds   = 24 * 60 * 60
	groupRefreshInterval  = 12 * time.Hour
	fileDownloadTTL       = 7 * 24 * time.Hour
)

type messengerOpts struct {
	autoAcceptGroupInvites bool

	network          transport.Network
	rnsConfig        string
	muninnServers    []string
	muninnServersSet bool
	peerFlag         muninn.PeerFlag
	chunkTTL         string
	defaultChunkTTL  string
	botUpdates       bool
}

// WithChunkTTL explicitly replaces the saved default, including when resetting to 1w.
func WithChunkTTL(value string) MessengerOption {
	return func(o *messengerOpts) { o.chunkTTL = value }
}

// WithDefaultChunkTTL supplies a file setting only when the database has no TTL.
func WithDefaultChunkTTL(value string) MessengerOption {
	return func(o *messengerOpts) { o.defaultChunkTTL = value }
}

func WithPeerFlag(flag muninn.PeerFlag) MessengerOption {
	return func(o *messengerOpts) {
		o.peerFlag = flag
	}
}

// WithMuninnServers replaces remembered candidates for startup selection and
// registration. When no client is supplied, the list can bootstrap a fresh DB.
func WithMuninnServers(servers []string) MessengerOption {
	return func(o *messengerOpts) { o.muninnServers = append([]string(nil), servers...); o.muninnServersSet = true }
}

// WithRNSNetwork transfers ownership of an initialized Reticulum endpoint to the core.
func WithRNSNetwork(n transport.Network) MessengerOption {
	return func(o *messengerOpts) { o.network = n }
}

// accountSnapshot keeps a single operation on one account while relogin
// replaces the device's keys. Key slices are immutable once parsed.
type accountSnapshot struct {
	Key, Username         string
	signPublic            ed25519.PublicKey
	signPrivate           ed25519.PrivateKey
	encPrivate, encPublic []byte
}

func (m *Messenger) account() accountSnapshot {
	m.identityMu.RLock()
	defer m.identityMu.RUnlock()
	return accountSnapshot{Key: m.Key, Username: m.Username, signPublic: m.signPublic, signPrivate: m.signPrivate, encPrivate: m.encPrivate, encPublic: m.encPublic}
}

type Messenger struct {
	autoAcceptGroupInvites bool

	profileMu         sync.RWMutex
	identityMu        sync.RWMutex
	legacy            legacyDevice
	messageEditMu     sync.Mutex
	rnsConnected      atomic.Bool
	rnsLastSuccess    atomic.Pointer[time.Time]
	rnsInboxServer    atomic.Value
	rnsScanJobs       chan rnsInboxScan
	rnsScanResults    chan rnsInboxScan
	rnsWake           chan struct{}
	connectionChanges chan struct{}
	ID                string
	Key               string
	Username          string

	signPublic  ed25519.PublicKey
	signPrivate ed25519.PrivateKey
	encPrivate  []byte
	encPublic   []byte

	muninnClient *muninn.Client
	transport    *transport.Manager
	peerMessages chan protocol.ChatMessage

	store *store.SQLiteStore

	peersMap map[string]muninn.Peer
	peers    []muninn.Peer
	mu       sync.RWMutex

	peerSubs        map[string]chan struct{}
	subsMu          sync.Mutex
	msgSubs         []chan ChatMessage
	msgSubsMu       sync.Mutex
	fileReadySubs   []chan FileReadyEvent
	fileReadySubsMu sync.Mutex
	registeredMap   map[string]bool
	registeredMu    sync.Mutex

	ctx          context.Context
	cancel       context.CancelFunc
	async        *asyncPool
	backgroundWG sync.WaitGroup
	shutdownOnce sync.Once
	peerFlag     muninn.PeerFlag
	downloadsDir string

	pendingFileDownloads map[string]*pendingFileDownload
	pendingMu            sync.Mutex
	downloadMu           sync.Mutex
	downloadContexts     map[string]fileDownloadContext

	processingMsg map[string]bool
	processingMu  sync.Mutex
	deliveryMu    sync.Mutex

	configMu           sync.RWMutex
	appConfig          *config.Config
	reloginMu          sync.Mutex
	reloginTransfer    *reloginTransferState
	stateSyncMu        sync.Mutex
	stateSyncRequested map[string]syncRequest
	stateSyncIncoming  map[string]*stateSyncIncomingTransfer
	stateSyncOutgoing  map[string]*stateSyncOutgoingTransfer
	replicaPeers       map[string]bool
}

var ErrMuninnAddressRequired = errors.New("Muninn RNS address is required (rns:// followed by 32 hex digits)")

// New uses the supplied client, or the saved Muninn address when client is nil.
func New(username string, muninnClient *muninn.Client, dbPath string, opts ...MessengerOption) (*Messenger, error) {
	var o messengerOpts
	for _, opt := range opts {
		opt(&o)
	}

	if o.network == nil && o.rnsConfig != "" {
		if err := rnsnet.ValidateConfig(o.rnsConfig); err != nil {
			return nil, err
		}
	}
	st, err := store.New(dbPath)
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}

	initialized := false
	network := o.network
	defer func() {
		if !initialized {
			if network != nil {
				network.Close()
			}
			st.Close()
		}
	}()

	dbDir := filepath.Dir(dbPath)
	if err := st.ImportLegacyFiles(dbDir); err != nil {
		log.Printf("import legacy config files: %v", err)
	}

	appCfg := &config.Config{DBPath: dbPath}
	storedCfg, cfgErr := st.LoadAppConfig()
	switch {
	case cfgErr == nil:
		*appCfg = *storedCfg
		appCfg.DBPath = dbPath
		if appCfg.Username == "" && username != "" {
			appCfg.Username = username
			log.Printf("messenger: using passed username (stored had empty)")
		}
	case errors.Is(cfgErr, store.ErrConfigNotFound):
		appCfg.Username = username
	default:
		return nil, fmt.Errorf("load saved config: %w", cfgErr)
	}

	// A send-specific TTL overrides this persistent setting in prepareOutgoingMessage.
	if o.chunkTTL != "" {
		if !config.ValidChunkTTL(o.chunkTTL) {
			return nil, fmt.Errorf("invalid chunk TTL: use 1d, 1w or 1m")
		}
		appCfg.ChunkTTL = o.chunkTTL
	} else if appCfg.ChunkTTL == "" {
		appCfg.ChunkTTL = o.defaultChunkTTL
	}
	if !config.ValidChunkTTL(appCfg.ChunkTTL) {
		// Earlier versions accepted arbitrary strings and used a week for them.
		if appCfg.ChunkTTL != "" {
			log.Printf("messenger: invalid saved chunk TTL, using %s", config.DefaultChunkTTL)
		}
		appCfg.ChunkTTL = config.DefaultChunkTTL
	}

	// Legacy databases can contain an HTTP directory and HTTP alternatives.
	// Never dial these endpoints or merge them into the new RNS configuration.
	// Explicit user input is always validated, including the complete list.
	var addresses []string
	if muninnClient != nil {
		addresses = append(addresses, muninnClient.BaseURL())
	}
	if o.muninnServersSet {
		addresses = append(addresses, o.muninnServers...)
	} else {
		for _, raw := range append([]string{appCfg.MuninnAddr}, appCfg.MuninnServers...) {
			if strings.HasPrefix(strings.TrimSpace(raw), "rns://") {
				addresses = append(addresses, raw)
			}
		}
	}
	addresses, err = muninn.NormalizeServers(addresses)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrMuninnAddressRequired, err)
	}
	if len(addresses) == 0 {
		return nil, ErrMuninnAddressRequired
	}
	if muninnClient == nil {
		muninnClient = muninn.NewClient(addresses[0])
	}

	// A saved path is a selection, even if it originally came from a default.
	// Losing the file must not silently replace the user's interface settings.
	if o.rnsConfig != "" {
		appCfg.RNSConfig = o.rnsConfig
	} else if appCfg.RNSConfig == "" {
		appCfg.RNSConfig = dbPath + ".rns/config"
		if network == nil {
			if err := rnsnet.InitDefaultConfig(appCfg.RNSConfig); err != nil {
				return nil, err
			}
		}
	} else if network == nil {
		if err := rnsnet.ValidateConfig(appCfg.RNSConfig); err != nil {
			return nil, fmt.Errorf("saved RNS configuration: %w", err)
		}
	}

	var signPub ed25519.PublicKey
	var signPriv ed25519.PrivateKey
	var encPriv, encPub []byte

	keysJSON, keysErr := st.GetKeysJSON()
	if keysErr == nil {
		signPub, signPriv, encPriv, encPub, err = crypto.ParseKeyFile([]byte(keysJSON))
		if err != nil {
			return nil, fmt.Errorf("parse stored keys: %w", err)
		}
	} else if !errors.Is(keysErr, store.ErrConfigNotFound) {
		return nil, fmt.Errorf("load keys: %w", keysErr)
	} else {
		signPub, signPriv, err = crypto.GenerateSigningKey()
		if err != nil {
			return nil, fmt.Errorf("generate signing key: %w", err)
		}
		encPriv, encPub, err = crypto.GenerateEncryptionKey()
		if err != nil {
			return nil, fmt.Errorf("generate encryption key: %w", err)
		}
		keyData, err := crypto.FormatKeyFile(signPub, signPriv, encPriv, encPub)
		if err != nil {
			return nil, fmt.Errorf("format keys: %w", err)
		}
		if err := st.SaveKeysJSON(string(keyData)); err != nil {
			return nil, fmt.Errorf("save keys: %w", err)
		}
	}

	if network == nil {
		n, err := rnsnet.New(appCfg.RNSConfig, dbPath+".rns/identity", rnsnet.PeerService)
		if err != nil {
			return nil, fmt.Errorf("start RNS: %w", err)
		}
		network = n
	}
	muninnClient.UseRNS(network)
	appCfg.MuninnServers = addresses
	// Probe configured candidates before opening any business connection.
	muninnClient.SetServers(appCfg.MuninnServers)
	if _, err := muninnClient.SelectFastest(context.Background()); err != nil {
		log.Printf("select Muninn: %v", err)
	}
	appCfg.MuninnAddr = muninnClient.BaseURL()
	appCfg.MuninnServers = muninnClient.OtherServers()
	if appCfg.PeerFlag == "" {
		appCfg.PeerFlag = "thin"
	}
	downloadsDir := filepath.Join(filepath.Dir(dbPath), "downloads", "huginn")
	if err := os.MkdirAll(downloadsDir, 0755); err != nil {
		return nil, fmt.Errorf("create downloads dir: %w", err)
	}

	peerMessages := make(chan protocol.ChatMessage, 100)
	peerID := network.Address()
	oldUsername := appCfg.Username
	if oldUsername == "" {
		oldUsername = peerID
	}
	key := oldUsername + ":" + crypto.EncodeKey(signPub)
	if o.botUpdates {
		st.EnableBotUpdates(crypto.EncodeKey(signPub))
	}
	var legacy legacyDevice
	if keysErr == nil {
		legacy, err = rememberLegacyDevice(st, appCfg.PeerID, key)
		if err != nil {
			return nil, fmt.Errorf("migrate device identity: %w", err)
		}
	}
	appCfg.PeerID = peerID
	if o.peerFlag != "" {
		appCfg.PeerFlag = string(o.peerFlag)
	}
	if err := st.SaveAppConfig(appCfg); err != nil {
		return nil, err
	}
	// A stopped device may have been offline longer than the message TTL.
	// Resolve its queue before any history can be read or retried.
	now := time.Now()
	if err := st.DeleteExpiredChunks(now); err != nil {
		return nil, fmt.Errorf("expire stored chunks: %w", err)
	}
	if err := st.DeleteExpiredPendingChunks(now); err != nil {
		return nil, fmt.Errorf("expire outgoing queue: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Messenger{
		autoAcceptGroupInvites: o.autoAcceptGroupInvites,

		legacy:            legacy,
		ID:                peerID,
		rnsWake:           make(chan struct{}, 1),
		rnsScanJobs:       make(chan rnsInboxScan, 1),
		rnsScanResults:    make(chan rnsInboxScan, 1),
		connectionChanges: make(chan struct{}, 1),
		Key:               key,
		Username:          oldUsername,

		peersMap:    make(map[string]muninn.Peer),
		signPublic:  signPub,
		signPrivate: signPriv,
		encPrivate:  encPriv,
		encPublic:   encPub,

		muninnClient:  muninnClient,
		peerMessages:  peerMessages,
		store:         st,
		peerSubs:      make(map[string]chan struct{}),
		ctx:           ctx,
		cancel:        cancel,
		peerFlag:      muninn.PeerFlag(appCfg.PeerFlag),
		downloadsDir:  downloadsDir,
		registeredMap: make(map[string]bool),

		pendingFileDownloads: make(map[string]*pendingFileDownload),
		processingMsg:        make(map[string]bool),
		appConfig:            appCfg,
		stateSyncRequested:   make(map[string]syncRequest),
		stateSyncIncoming:    make(map[string]*stateSyncIncomingTransfer),
		stateSyncOutgoing:    make(map[string]*stateSyncOutgoingTransfer),
		replicaPeers:         make(map[string]bool),
	}
	m.async = newAsyncPool(ctx, asyncWorkerCount, asyncQueueSize)

	m.transport, err = transport.New(network, transport.Handlers{
		AccountKey:  func() string { return m.account().Key },
		ChatMsgChan: peerMessages, ChunkStore: m.handleChunkStore, ChunkGet: m.handleChunkGet,
		ReloginReq: m.handleReloginRequest, ReloginResp: m.handleReloginResponse, ReloginChunk: m.handleReloginChunk,
		StateSyncReq: m.handleStateSyncRequest, StateSyncManifest: m.handleStateSyncManifest,
		StateSyncChunk: m.handleStateSyncChunk, StateSyncAck: m.handleStateSyncAck,
		PeerConnected: m.handlePeerConnected, PeerDisconnected: m.handlePeerDisconnected,
	})
	if err != nil {
		cancel()
		m.async.wait()
		return nil, err
	}
	storedPeers, _ := st.GetStoredPeers()
	for _, sp := range storedPeers {
		munPeer := sp.ToMuninnPeer()
		m.peersMap[munPeer.Key()] = munPeer
		m.peers = append(m.peers, munPeer)
	}

	network.OnNotification(func(address string, data []byte) {
		if m.rnsInboxServer.Load() == "rns://"+address && string(data) == "muninn/inbox/v1" {
			m.wakeRNS()
		}
	})
	m.startBackground(m.rnsInboxScanLoop)
	m.startBackground(m.rnsInboxLoop)
	m.startBackground(m.groupRefreshLoop)
	m.startBackground(m.processPeerMessages)
	m.startBackground(m.stateSyncLoop)
	m.startBackground(m.pendingChunkLoop)
	m.startBackground(m.fileDownloadLoop)
	m.startBackground(m.chunkCleanupLoop)
	m.async.trySubmit(m.resumeFileDownloads)

	initialized = true
	return m, nil
}

func (m *Messenger) startBackground(fn func()) {
	m.backgroundWG.Add(1)
	go func() {
		defer m.backgroundWG.Done()
		fn()
	}()
}

// Register renews the signed binding even when the previous registration is still cached.
func (m *Messenger) Register() error { return m.register(true) }

// EnsureRegistered lets startup and the inbox loop share one registration.
func (m *Messenger) EnsureRegistered() error { return m.register(false) }

func (m *Messenger) register(force bool) error {
	m.registeredMu.Lock()
	account := m.account()
	sign := crypto.EncodeKey(account.signPublic)
	key := account.Username + ":" + sign
	if !force && m.registeredMap[key] {
		m.registeredMu.Unlock()
		return nil
	}
	req := &muninn.RegisterRequest{
		MuninnServers: m.Config().MuninnServers,
		ID:            m.ID,
		Login:         account.Username,
		EncryptionKey: crypto.EncodeKey(account.encPublic),
		SignatureKey:  sign,
		TTLSeconds:    peerTTLSeconds,
		PeerFlag:      m.peerFlag,
	}
	signRNSRegistration(req, account.signPrivate)
	err := m.muninnClient.Register(m.ctx, req)
	if err == nil {
		m.registeredMap[key] = true
	}
	m.registeredMu.Unlock()
	if err != nil {
		return err
	}
	m.registerStoredGroupPeers()
	m.scheduleReplicaConnections()
	return nil
}

func (m *Messenger) scheduleReplicaConnections() {
	if m.async != nil {
		m.async.trySubmit(m.refreshReplicaConnections)
	}
}

func (m *Messenger) processReceivedFile(f FileMeta, senderID string) {
	m.processReceivedFileFromPeer(f, senderID, "")
}

func (m *Messenger) processReceivedFileFromPeer(f FileMeta, senderID, preferredPeerID string) {
	account := m.account()
	if !m.tryProcessMsg("file:" + f.FileID) {
		return
	}
	requested := false
	defer func() {
		m.releaseProcessMsg("file:" + f.FileID)
		// An immediate response may have arrived while this pass held the lock.
		if requested {
			m.scheduleReadyFile(f.FileID)
		}
	}()
	state, proceed := m.prepareFileDownload(f, senderID)
	if !proceed {
		m.endFileDownload(f.FileID)
		return
	}
	ctx, firstPass, err := m.beginFileDownload(f.FileID)
	if err != nil {
		return
	}
	chunkMap, err := m.store.ListChunks(f.FileID)
	if err != nil {
		log.Printf("list chunks for file %s: %v", f.FileID, err)
		return
	}

	// The local cache may also contain late or invalid indices.
	for index := range chunkMap {
		if index < 0 || index >= f.TotalChunks {
			delete(chunkMap, index)
		}
	}
	if len(chunkMap) < f.TotalChunks {
		// A matching user file can supply a local copy without a network
		// request, but the original must never become a managed download.
		if len(chunkMap) == 0 && firstPass && f.Filename != "" {
			candidate := filepath.Join(m.DownloadsDir(), downloadName(f.Filename))
			if info, statErr := os.Lstat(candidate); statErr == nil && info.Mode().IsRegular() && info.Size() <= int64(f.TotalChunks)*chunk.ChunkSize {
				if data, readErr := os.ReadFile(candidate); readErr == nil && chunk.ComputeHash(data) == f.FileHash {
					m.finishFile(ctx, f, senderID, preferredPeerID, data)
					return
				}
			}
		}

		saved, err := m.store.IsSavedFile(f.FileID)
		if err != nil {
			return
		}
		if state.StoppedAt != nil || (!saved && !time.Now().Before(state.ExpiresAt)) {
			if state.StoppedAt == nil {
				if err := m.store.MarkFileDownloadStopped(f.FileID, time.Now()); err != nil {
					log.Printf("stop expired file download %s: %v", f.FileID, err)
				}
				log.Printf("file %s download expired after %s; stopping with %d/%d chunks", f.FileID, fileDownloadTTL, len(chunkMap), f.TotalChunks)
			}
			m.removePendingFileDownload(f.FileID)
			m.endFileDownload(f.FileID)
			return
		}
		log.Printf("file %s: have %d/%d chunks, requesting missing from peers", f.FileID, len(chunkMap), f.TotalChunks)
		m.pendingMu.Lock()
		if ctx.Err() != nil {
			m.pendingMu.Unlock()
			return
		}
		if m.pendingFileDownloads == nil {
			m.pendingFileDownloads = make(map[string]*pendingFileDownload)
		}
		m.pendingFileDownloads[f.FileID] = &pendingFileDownload{
			fileMeta:        f,
			senderID:        senderID,
			preferredPeerID: preferredPeerID,
		}
		m.pendingMu.Unlock()
		m.requestMissingFileChunks(ctx, f, chunkMap, senderID, preferredPeerID)
		requested = ctx.Err() == nil
		return
	}

	// The identity in the message is the signer's full key. No directory
	// round trip is required to verify a known contact while offline.
	senderSignKey := account.signPublic
	if senderID != account.Key {
		var sig string
		if i := strings.LastIndexByte(senderID, ':'); i >= 0 {
			sig = senderID[i+1:]
		} else {
			peer := m.findPeerByKeyWithContext(ctx, senderID)
			if peer != nil {
				sig = peer.SignatureKey
			}
		}
		senderSignKey, err = crypto.DecodeKey(sig)
	}
	if err != nil || len(senderSignKey) != ed25519.PublicKeySize {
		m.failFile(ctx, f, senderID, preferredPeerID, "sender", false)
		return
	}
	aesKey, err := crypto.DecodeKey(f.DecryptionKey)
	if err != nil || len(aesKey) != 32 {
		m.failFile(ctx, f, senderID, preferredPeerID, "key", false)
		return
	}
	envelopes := make([]chunk.Envelope, f.TotalChunks)
	for i := range envelopes {
		if ctx.Err() != nil {
			return
		}
		env, err := chunk.UnmarshalEnvelope(chunkMap[i])
		if err != nil || env.MessageID != f.FileID || env.ChunkIndex != i || env.TotalChunks != f.TotalChunks {
			m.failFile(ctx, f, senderID, preferredPeerID, "corrupt", true)
			return
		}
		envelopes[i] = env
	}
	plaintext, err := chunk.AssembleAndDecryptFile(envelopes, aesKey, senderSignKey)
	if err != nil || chunk.ComputeHash(plaintext) != f.FileHash {
		m.failFile(ctx, f, senderID, preferredPeerID, "corrupt", true)
		return
	}
	m.finishFile(ctx, f, senderID, preferredPeerID, plaintext)
}

func (m *Messenger) finishFile(ctx context.Context, f FileMeta, senderID, preferred string, data []byte) {
	path, err := m.publishDownload(ctx, f.FileID, f.Filename, data)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, store.ErrDownloadNotActive) {
			m.failFile(ctx, f, senderID, preferred, "write", false)
		}
		return
	}
	m.endFileDownload(f.FileID)
	m.removePendingFileDownload(f.FileID)
	m.notifyFileReady(FileReadyEvent{FileID: f.FileID, FilePath: path, Filename: f.Filename, SenderID: senderID})
}

func (m *Messenger) failFile(ctx context.Context, f FileMeta, senderID, preferred, reason string, corrupt bool) {
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	retry, err := m.store.FailDownload(f.FileID, reason, corrupt, time.Now())
	if err != nil {
		log.Printf("record download failure: %v", err)
		return
	}
	if !retry {
		m.cancelDownloadLocked(f.FileID)
		return
	}
	// The next regular pass fetches a fresh copy. Do not retry recursively
	// from a network callback or spin on an unavailable sender.
	m.pendingMu.Lock()
	if m.pendingFileDownloads == nil {
		m.pendingFileDownloads = make(map[string]*pendingFileDownload)
	}
	m.pendingFileDownloads[f.FileID] = &pendingFileDownload{fileMeta: f, senderID: senderID, preferredPeerID: preferred}
	m.pendingMu.Unlock()
}

func (m *Messenger) prepareFileDownload(f FileMeta, senderID string) (store.FileDownloadState, bool) {
	state, err := m.store.TrackFileDownload(f.FileID, f.Filename, f.TotalChunks, time.Now(), fileDownloadTTL)
	if err != nil {
		log.Printf("track file download: %v", err)
		return state, false
	}
	if state.CancelledAt != nil || state.StoppedAt != nil || state.CompletedAt != nil || f.TotalChunks <= 0 {
		m.removePendingFileDownload(f.FileID)
		return state, false
	}
	return state, true
}

// A relogin or a cancellation can invalidate a job before a worker starts it.
func (m *Messenger) processQueuedFile(pd *pendingFileDownload) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	m.pendingMu.Lock()
	active := m.pendingFileDownloads[pd.fileMeta.FileID] == pd
	m.pendingMu.Unlock()
	if active {
		m.processReceivedFileFromPeer(pd.fileMeta, pd.senderID, pd.preferredPeerID)
	}
}

func (m *Messenger) scheduleReadyFile(id string) {
	if m.async == nil {
		return
	}
	m.pendingMu.Lock()
	pd := m.pendingFileDownloads[id]
	m.pendingMu.Unlock()
	if pd == nil || pd.fileMeta.TotalChunks <= 0 {
		return
	}
	m.processingMu.Lock()
	busy := m.processingMsg["file:"+id]
	m.processingMu.Unlock()
	if !busy && m.store.HasFileChunks(id, pd.fileMeta.TotalChunks) {
		m.async.trySubmit(func() { m.processQueuedFile(pd) })
	}
}

func (m *Messenger) removePendingFileDownload(fileID string) {
	m.pendingMu.Lock()
	delete(m.pendingFileDownloads, fileID)
	m.pendingMu.Unlock()
}

func (m *Messenger) checkPendingFileDownloads() {
	m.pendingMu.Lock()
	fileIDs := make([]string, 0, len(m.pendingFileDownloads))
	for fileID := range m.pendingFileDownloads {
		fileIDs = append(fileIDs, fileID)
	}
	m.pendingMu.Unlock()

	for _, fileID := range fileIDs {
		m.pendingMu.Lock()
		pd, ok := m.pendingFileDownloads[fileID]
		m.pendingMu.Unlock()
		if !ok {
			continue
		}
		m.processQueuedFile(pd)
	}
}

func (m *Messenger) fileDownloadLoop() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.checkPendingFileDownloads()
		case <-m.ctx.Done():
			return
		}
	}
}

func (m *Messenger) SubscribeFileReady() chan FileReadyEvent {
	ch := make(chan FileReadyEvent, 50)
	m.fileReadySubsMu.Lock()
	m.fileReadySubs = append(m.fileReadySubs, ch)
	m.fileReadySubsMu.Unlock()
	return ch
}

func (m *Messenger) UnsubscribeFileReady(ch chan FileReadyEvent) {
	m.fileReadySubsMu.Lock()
	for i, c := range m.fileReadySubs {
		if c == ch {
			m.fileReadySubs = append(m.fileReadySubs[:i], m.fileReadySubs[i+1:]...)
			close(ch)
			break
		}
	}
	m.fileReadySubsMu.Unlock()
}

func (m *Messenger) notifyFileReady(evt FileReadyEvent) {
	m.fileReadySubsMu.Lock()
	for _, sub := range m.fileReadySubs {
		select {
		case sub <- evt:
		default:
		}
	}
	m.fileReadySubsMu.Unlock()
}

func (m *Messenger) DownloadsDir() string {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	return m.downloadsDir
}

func (m *Messenger) SetDownloadsDir(dir string) {
	m.configMu.Lock()
	defer m.configMu.Unlock()
	m.downloadsDir = dir
}

func (m *Messenger) Config() *config.Config {
	m.configMu.RLock()
	cfg := copyConfig(m.appConfig)
	m.configMu.RUnlock()
	if m.muninnClient != nil {
		selectConfiguredMuninn(cfg, m.muninnClient.BaseURL())
	}
	return cfg
}

func copyConfig(cfg *config.Config) *config.Config {
	if cfg == nil {
		return &config.Config{}
	}
	copy := *cfg
	copy.MuninnServers = append([]string(nil), cfg.MuninnServers...)
	return &copy
}

func (m *Messenger) validatedConfig(cfg *config.Config) (*config.Config, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config is nil")
	}
	if strings.ContainsRune(cfg.RNSConfig, 0) {
		return nil, fmt.Errorf("invalid RNS configuration path")
	}
	if cfg.ChunkTTL != "" && !config.ValidChunkTTL(cfg.ChunkTTL) {
		return nil, fmt.Errorf("invalid chunk TTL: use 1d, 1w or 1m")
	}
	saved := copyConfig(cfg)
	// Device addresses are derived from the local RNS identity.
	if m.ID != "" {
		saved.PeerID = m.ID
	}
	addresses := append([]string(nil), saved.MuninnServers...)
	if saved.MuninnAddr != "" {
		addresses = append([]string{saved.MuninnAddr}, addresses...)
	}
	addresses, err := muninn.NormalizeServers(addresses)
	if err != nil {
		return nil, err
	}
	if len(addresses) == 0 {
		return nil, ErrMuninnAddressRequired
	}
	saved.MuninnAddr = addresses[0]
	saved.MuninnServers = addresses[1:]
	return saved, nil
}

func (m *Messenger) SaveConfig(cfg *config.Config) error {
	saved, err := m.validatedConfig(cfg)
	if err != nil {
		return err
	}
	m.configMu.Lock()
	defer m.configMu.Unlock()
	if saved.RNSConfig != "" && (m.appConfig == nil || saved.RNSConfig != m.appConfig.RNSConfig) {
		if err := rnsnet.ValidateConfig(saved.RNSConfig); err != nil {
			return err
		}
	}
	if err := m.store.SaveAppConfig(saved); err != nil {
		return err
	}
	m.appConfig = saved
	// A replacement excluding the active server takes effect on recreation.
	// Do not reinsert a server that the user explicitly removed.
	if m.muninnClient != nil && containsMuninn(saved, m.muninnClient.BaseURL()) {
		m.muninnClient.SetServers(append([]string{saved.MuninnAddr}, saved.MuninnServers...))
	}
	return nil
}

func containsMuninn(cfg *config.Config, address string) bool {
	if cfg.MuninnAddr == address {
		return true
	}
	for _, candidate := range cfg.MuninnServers {
		if candidate == address {
			return true
		}
	}
	return false
}

// Reorder the saved list without importing stale candidates from a concurrent
// connection switch after a manual edit.
func selectConfiguredMuninn(cfg *config.Config, address string) bool {
	if !containsMuninn(cfg, address) {
		return false
	}
	addresses := append([]string{cfg.MuninnAddr}, cfg.MuninnServers...)
	cfg.MuninnAddr = address
	cfg.MuninnServers = []string{}
	for _, candidate := range addresses {
		if candidate != address {
			cfg.MuninnServers = append(cfg.MuninnServers, candidate)
		}
	}
	return true
}

func (m *Messenger) Shutdown() {
	m.shutdownOnce.Do(func() {
		m.cancel()
		delCtx, delCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer delCancel()
		m.muninnClient.Delete(delCtx, m.ID)
		m.transport.CloseAll()
		m.backgroundWG.Wait()
		m.async.wait()
		m.store.Close()
	})
}
