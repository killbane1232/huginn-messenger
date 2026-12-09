package messenger

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/store"
	//"runtime/debug"
)

func (m *Messenger) peerRefreshLoop() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.checkPendingMessages()
		case <-m.ctx.Done():
			return
		}
	}
}

func (m *Messenger) SearchPeers(query string) []muninn.Peer {
	// Searching must never enumerate the directory or import remote contacts.
	// Unknown recipients are resolved separately by their exact shared key.
	q := strings.ToLower(strings.TrimSpace(query))
	stored, err := m.store.GetStoredPeers()
	result := make([]muninn.Peer, 0, len(stored))
	if err != nil {
		return result
	}
	local := make([]muninn.Peer, 0, len(stored))
	for _, s := range stored {
		local = append(local, s.ToMuninnPeer())
	}
	for _, p := range m.withPeerNames(local) {
		if p.Key() != m.Key && (strings.Contains(strings.ToLower(p.Key()), q) || strings.Contains(strings.ToLower(p.CustomName), q)) {
			result = append(result, p)
		}
	}
	return result
}

func (m *Messenger) upsertPeer(peerID, peerKey, login, encryptionKey, signatureKey string, lastSeen time.Time, ttlSeconds int, isFake bool) {
	login = (muninn.Peer{
		ID:           peerID,
		Login:        login,
		SignatureKey: signatureKey,
		IsFake:       isFake,
	}).DisplayLogin()
	m.mu.Lock()
	peer, found := m.peersMap[peerKey]
	if found {
		if peerID != "" {
			if !slices.Contains(peer.IDS, peerID) {
				peer.IDS = append(slices.Clone(peer.IDS), peerID)
			}
			peer.ID = peerID
		}
		peer.Login = login
		if encryptionKey != "" {
			peer.EncryptionKey = encryptionKey
		}
		if signatureKey != "" {
			peer.SignatureKey = signatureKey
		}
		peer.LastSeen = lastSeen
		peer.TTLSeconds = ttlSeconds
		peer.IsFake = isFake
	} else {
		peer = muninn.Peer{
			ID:            peerID,
			Login:         login,
			EncryptionKey: encryptionKey,
			SignatureKey:  signatureKey,
			LastSeen:      lastSeen,
			TTLSeconds:    ttlSeconds,
			IsFake:        isFake,
		}
		if peerID != "" {
			peer.IDS = []string{peerID}
		}
	}
	m.peersMap[peerKey] = peer
	// Persist updates as well as new contacts, retaining keys omitted by a
	// partial presence response. Offline sending must work after a restart.
	if err := m.store.StorePeer(login, peerKey, peer.EncryptionKey, peer.SignatureKey, lastSeen, isFake); err != nil {
		log.Printf("store peer %s: %v", peerID, err)
	}
	m.peers = m.PeerSlice()
	m.mu.Unlock()

	m.publishPeers()
}

func (m *Messenger) publishPeers() {
	m.subsMu.Lock()
	for _, ch := range m.peerSubs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	m.subsMu.Unlock()
}

func (m *Messenger) GetPeers() []muninn.Peer {
	m.mu.RLock()
	result := make([]muninn.Peer, 0, len(m.peers))
	for _, p := range m.peers {
		if p.Key() != m.Key {
			result = append(result, p)
		}
	}
	m.mu.RUnlock()
	return m.withPeerNames(result)
}

func (m *Messenger) IsPeerConnected(peerID string) bool {
	return m.rtcManager.IsConnected(peerID)
}

func (m *Messenger) getConnectedPeers() []muninn.Peer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var online []muninn.Peer
	for _, p := range m.peers {
		for _, pid := range p.IDS {
			if pid != m.ID && m.IsPeerConnected(pid) {
				online = append(online, p)
				break
			}
		}
	}
	return online
}

func (m *Messenger) IsPeerOnline(peerID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, p := range m.peers {
		for _, pid := range p.IDS {
			if pid == peerID && !p.IsFake && p.TTLSeconds > 0 {
				return p.LastSeen.Add(time.Duration(p.TTLSeconds) * time.Second).After(time.Now())
			}
		}
	}
	return false
}

func (m *Messenger) IsPeerOnlineByKey(key string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, p := range m.peers {
		if p.Key() == key && !p.IsFake && p.TTLSeconds > 0 {
			return p.LastSeen.Add(time.Duration(p.TTLSeconds) * time.Second).After(time.Now())
		}
	}
	return false
}

func (m *Messenger) getOnlinePeers() []muninn.Peer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var online []muninn.Peer
	for _, p := range m.peers {
		for _, pid := range p.IDS {
			if pid != m.ID && p.LastSeen.After(time.Now().Add(time.Duration(-p.TTLSeconds/2)*time.Second)) {
				online = append(online, p)
				break
			}
		}
	}
	return online
}

func (m *Messenger) findPeerByID(id string) *muninn.Peer {
	m.mu.RLock()
	for _, p := range m.peers {
		if slices.Contains(p.IDS, id) {
			m.mu.RUnlock()
			return &p
		}
	}
	m.mu.RUnlock()

	stored, err := m.muninnClient.Get(m.ctx, id)
	if err != nil || stored == nil {
		return nil
	}

	m.upsertPeer(stored.ID, stored.Key(), stored.Login, stored.EncryptionKey, stored.SignatureKey, stored.LastSeen, stored.TTLSeconds, stored.IsFake)

	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, p := range m.peers {
		if slices.Contains(p.IDS, id) {
			return &p
		}
	}
	return nil
}

func (m *Messenger) findPeerByKey(key string) *muninn.Peer {
	return m.findPeerByKeyWithContext(m.ctx, key)
}

func (m *Messenger) findPeerByKeyWithContext(ctx context.Context, key string) *muninn.Peer {
	if peer := m.cachedPeerByKey(key); peer != nil {
		return peer
	}

	// A contact may have been imported or found in SQLite after startup.
	// Its encryption/signature keys suffice; an active endpoint is optional.
	if stored, err := m.store.GetStoredPeer(key); err == nil {
		m.mu.Lock()
		peer, exists := m.peersMap[key]
		if !exists {
			peer = stored.ToMuninnPeer()
			m.peersMap[key] = peer
			m.peers = m.PeerSlice()
		}
		m.mu.Unlock()
		return &peer
	}

	return m.refreshPeerByKey(ctx, key)
}

func (m *Messenger) cachedPeerByKey(key string) *muninn.Peer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	peer, exists := m.peersMap[key]
	if !exists {
		return nil
	}
	peer.IDS = slices.Clone(peer.IDS)
	return &peer
}

// refreshPeerByKey resolves network endpoints when a transport needs them.
// A directory failure must not discard the locally known identity.
func (m *Messenger) refreshPeerByKey(ctx context.Context, key string) *muninn.Peer {
	login, signature, ok := strings.Cut(key, ":")
	if !ok || login == "" || signature == "" {
		return m.cachedPeerByKey(key)
	}
	stored, err := m.muninnClient.GetAllByKey(ctx, login, signature)
	if err == nil {
		for _, p := range stored {
			m.upsertPeer(p.ID, p.Key(), p.Login, p.EncryptionKey, p.SignatureKey, p.LastSeen, p.TTLSeconds, p.IsFake)
		}
	}
	return m.cachedPeerByKey(key)
}

func (m *Messenger) ConnectPeer(toPeerID string) error {
	if m.rnsNetwork != nil {
		return m.rtcManager.ConnectRNS(m.ctx, toPeerID)
	}
	if m.rtcManager.HasConnection(toPeerID) {
		return nil
	}
	m.mu.Lock()
	if _, ok := m.peersConnecting[toPeerID]; ok {
		m.mu.Unlock()
		return nil
	}
	m.peersConnecting[toPeerID] = struct{}{}
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.peersConnecting, toPeerID)
		m.mu.Unlock()
	}()

	offer, err := m.rtcManager.CreateOffer(toPeerID)
	if err != nil {
		return fmt.Errorf("create offer: %w", err)
	}
	offerData, _ := json.Marshal(offer)

	// The reconnect loop owns connection attempts and server selection. While
	// signaling reconnects, the offer can use HTTP on the same selected server.
	if m.wsClient != nil && m.wsClient.IsConnected() {
		if err := m.wsClient.ConnectToPeer(m.ctx, toPeerID, string(offerData)); err == nil {
			log.Printf("webrtc offer sent to %s via rtc relay", toPeerID)
			return nil
		}
		log.Printf("rtc connect peer failed, fallback to http: %v", err)
	}

	sig := muninn.Signal{From: m.ID, Type: "offer", Data: string(offerData)}
	if err := m.muninnClient.SendSignal(m.ctx, toPeerID, sig); err != nil {
		return fmt.Errorf("send signal: %w", err)
	}
	log.Printf("webrtc offer sent to %s via http signal", toPeerID)
	return nil
}

func (m *Messenger) DisconnectPeer(toPeerID string) {
	m.rtcManager.Close(toPeerID)
	log.Printf("disconnected peer %s", toPeerID)
}

func (m *Messenger) PeerSlice() []muninn.Peer {
	s := make([]muninn.Peer, 0, len(m.peersMap))
	for _, v := range m.peersMap {
		s = append(s, v)
	}
	return s
}

func (m *Messenger) GetContacts() ([]store.StoredPeer, error) {
	return m.store.GetStoredPeers()
}

func (m *Messenger) SubscribePeers() chan struct{} {
	ch := make(chan struct{}, 1)
	m.subsMu.Lock()
	m.peerSubs[fmt.Sprintf("%p", ch)] = ch
	m.subsMu.Unlock()
	return ch
}

func (m *Messenger) UnsubscribePeers(ch chan struct{}) {
	m.subsMu.Lock()
	for id, c := range m.peerSubs {
		if c == ch {
			delete(m.peerSubs, id)
			close(ch)
			break
		}
	}
	m.subsMu.Unlock()
}

// SetPeerName affects only this account's private replicated state.
func (m *Messenger) SetPeerName(key, name string) error {
	if err := m.store.SetPeerName(key, name); err != nil {
		return err
	}
	m.publishPeers()
	return nil
}

func (m *Messenger) withPeerNames(peers []muninn.Peer) []muninn.Peer {
	names, err := m.store.GetPeerNames()
	if err != nil {
		return peers
	}
	byKey := make(map[string]string, len(names))
	for _, name := range names {
		byKey[name.PeerKey] = name.Name
	}
	for i := range peers {
		peers[i].CustomName = byKey[peers[i].Key()]
		delete(byKey, peers[i].Key())
	}
	// A shared link can be renamed while offline, before delivery keys exist.
	// Do not insert this placeholder into the delivery cache or stored_peers.
	for _, name := range names {
		if byKey[name.PeerKey] == "" || name.PeerKey == m.Key {
			continue
		}
		login, signature, _ := strings.Cut(name.PeerKey, ":")
		peers = append(peers, muninn.Peer{Login: login, SignatureKey: signature, CustomName: name.Name})
	}
	return peers
}
