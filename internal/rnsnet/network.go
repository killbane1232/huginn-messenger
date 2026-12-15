// Package rnsnet embeds the pinned Go Reticulum stack. No Python process or
// application-level route forwarding is used.
package rnsnet

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"git.quad4.io/reticulum/Reticulum-Go/pkg/common"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/destination"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/identity"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/link"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/node"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/packet"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/reticulumconfig"
)

var activeInstance atomic.Bool

const PeerService = "huginn.peer.v1"
const APIService = "muninn.api.v1"
const MaxPayload = 4 << 20

type Handler func(peer string, data []byte) ([]byte, error)
type response struct {
	Data  []byte `json:"data,omitempty"`
	Error string `json:"error,omitempty"`
}
type session struct {
	link *link.Link
	gate chan struct{}
}

type Network struct {
	node         *node.Node
	identity     *identity.Identity
	destination  *destination.Destination
	ctx          context.Context
	cancel       context.CancelFunc
	mu           sync.Mutex
	sessions     map[string]*session
	incoming     map[string][]*link.Link
	dialing      map[string]chan struct{}
	notification func(string, []byte)
	connected    func(string)
	disconnected func(string)
	once         sync.Once
	wg           sync.WaitGroup
}

func ParseAddress(raw string) (string, error) {
	raw = strings.TrimPrefix(strings.TrimSpace(raw), "rns://")
	decoded, err := hex.DecodeString(raw)
	if err != nil || len(decoded) != 16 {
		return "", fmt.Errorf("invalid RNS destination: %q", raw)
	}
	return hex.EncodeToString(decoded), nil
}

func PeerID(id *identity.Identity) string {
	return hex.EncodeToString(destination.Hash(id, "huginn", "peer", "v1"))
}

// InitDefaultConfig is for first run only, when the caller supplied no path.
// Never truncate a configuration, including one created by a concurrent start.
func InitDefaultConfig(path string) error {
	if _, err := os.Lstat(path); err == nil {
		return ValidateConfig(path)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("RNS configuration: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return fmt.Errorf("RNS configuration directory: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if os.IsExist(err) {
		return ValidateConfig(path)
	}
	if err != nil {
		return fmt.Errorf("create RNS configuration: %w", err)
	}
	const template = "[reticulum]\n  share_instance = No\n  enable_transport = No\n[interfaces]\n"
	_, writeErr := f.WriteString(template)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return fmt.Errorf("write RNS configuration %q: %w", path, err)
	}
	return nil
}

// ValidateConfig performs the same read as New without starting Reticulum or
// touching its state. This is safe before committing settings or replacing a node.
func ValidateConfig(path string) error {
	_, err := readConfig(path)
	return err
}

func readConfig(path string) (*common.ReticulumConfig, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("RNS config path is required")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("RNS configuration path: %w", err)
	}
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return nil, fmt.Errorf("RNS configuration file missing, check the path or supply an existing file: %w", err)
	}
	if err != nil {
		return nil, fmt.Errorf("RNS configuration: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("RNS configuration %q must be a regular file", path)
	}
	cfg, err := reticulumconfig.LoadConfig(path)
	if err != nil {
		return nil, fmt.Errorf("read RNS configuration %q: %w", path, err)
	}
	return cfg, nil
}

func hasEnabledInterface(cfg *common.ReticulumConfig) bool {
	for _, iface := range cfg.Interfaces {
		if iface != nil && iface.Enabled && iface.Type != "" {
			return true
		}
	}
	return false
}

// New opens an existing RNS config file. All stack state stays next to it.
func New(configPath, keyPath, service string) (*Network, error) {
	if !activeInstance.CompareAndSwap(false, true) {
		return nil, errors.New("only one native RNS instance per process is supported")
	}
	started := false
	defer func() {
		if !started {
			activeInstance.Store(false)
		}
	}()
	cfg, err := readConfig(configPath)
	if err != nil {
		return nil, err
	}
	if !hasEnabledInterface(cfg) {
		log.Printf("RNS configuration %q has no enabled interfaces. Configure and enable an interface under [interfaces], then restart to reach other nodes.", cfg.ConfigPath)
	}
	// The embedding application owns process permissions and lifetime.
	cfg.EnableSandbox = false
	cfg.ShareInstance = false
	cfg.LogLevel = 1
	if err = os.MkdirAll(filepath.Dir(keyPath), 0700); err != nil {
		return nil, err
	}
	var id *identity.Identity
	if _, err = os.Stat(keyPath); err == nil {
		id, err = identity.FromFile(keyPath)
	} else if os.IsNotExist(err) {
		id, err = identity.New()
		if err == nil {
			err = id.ToFile(keyPath)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("RNS identity: %w", err)
	}
	n, err := node.New(cfg)
	if err != nil {
		return nil, err
	}
	if err = n.Start(); err != nil {
		_ = n.Stop()
		return nil, err
	}
	parts := strings.Split(service, ".")
	dest, err := destination.New(id, destination.In|destination.Out, destination.Single, parts[0], n.Transport(), parts[1:]...)
	if err != nil {
		_ = n.Stop()
		return nil, err
	}
	_ = dest.SetMaxRequestSize(2*MaxPayload + 4096)
	dest.AcceptsLinks(true)
	ctx, cancel := context.WithCancel(context.Background())
	net := &Network{node: n, identity: id, destination: dest, ctx: ctx, cancel: cancel, sessions: map[string]*session{}, incoming: map[string][]*link.Link{}, dialing: map[string]chan struct{}{}}
	dest.SetLinkEstablishedCallback(func(value any) {
		l, ok := value.(*link.Link)
		if !ok {
			return
		}
		l.SetRemoteIdentifiedCallback(func(l *link.Link, remote *identity.Identity) {
			// RNS request handlers belong to the inbound destination. Replies
			// use this Link, but reverse application requests need their own
			// outgoing Link to the peer's registered destination.
			peer := PeerID(remote)
			net.mu.Lock()
			net.incoming[peer] = append(net.incoming[peer], l)
			cb := net.connected
			net.mu.Unlock()
			l.SetLinkClosedCallback(func(closed *link.Link) {
				net.mu.Lock()
				links := net.incoming[peer]
				for i, candidate := range links {
					if candidate == closed {
						links = append(links[:i], links[i+1:]...)
						break
					}
				}
				if len(links) == 0 {
					delete(net.incoming, peer)
				} else {
					net.incoming[peer] = links
				}
				disconnected := net.disconnected
				net.mu.Unlock()
				if disconnected != nil && !net.IsConnected(peer) {
					disconnected(peer)
				}
			})
			if cb != nil {
				cb(peer)
			}
		})
	})
	net.wg.Add(1)
	go func() {
		defer net.wg.Done()
		// Interfaces connect asynchronously. Announce once they can carry traffic.
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				_ = dest.Announce(false, nil, nil)
				timer.Reset(30 * time.Second)
			}
		}
	}()
	started = true
	return net, nil
}

func (n *Network) Context() context.Context { return n.ctx }

func (n *Network) OnNotification(fn func(string, []byte)) {
	n.mu.Lock()
	n.notification = fn
	n.mu.Unlock()
}

// Notify is a hint, not durable delivery. Callers must also reconcile state.
func (n *Network) Notify(peer string, data []byte) bool {
	if len(data) > 128 {
		return false
	}
	n.mu.Lock()
	links := append([]*link.Link(nil), n.incoming[peer]...)
	n.mu.Unlock()
	for _, l := range links {
		if l.IsActive() && l.SendPacket(data) == nil {
			return true
		}
	}
	return false
}

func (n *Network) Done() <-chan struct{} { return n.ctx.Done() }

func (n *Network) Address() string { return hex.EncodeToString(n.destination.GetHash()) }
func (n *Network) OnPeers(connected, disconnected func(string)) {
	n.mu.Lock()
	n.connected, n.disconnected = connected, disconnected
	n.mu.Unlock()
}
func (n *Network) remember(address string, l *link.Link) *session {
	l.SetPacketCallback(func(data []byte, _ *packet.Packet) {
		// The outgoing destination is authenticated by the Link handshake.
		n.mu.Lock()
		fn := n.notification
		n.mu.Unlock()
		if fn != nil && len(data) <= 128 {
			fn(address, data)
		}
	})
	n.mu.Lock()
	if old := n.sessions[address]; old != nil && old.link == l {
		n.mu.Unlock()
		return old
	}

	s := &session{link: l, gate: make(chan struct{}, 1)}
	n.sessions[address] = s
	connected := n.connected
	n.mu.Unlock()
	l.SetLinkClosedCallback(func(closed *link.Link) {
		n.mu.Lock()
		current := n.sessions[address]
		cb := n.disconnected
		if current != nil && current.link == closed {
			delete(n.sessions, address)
		} else {
			cb = nil
		}
		n.mu.Unlock()
		if cb != nil {
			cb(address)
		}
	})
	if connected != nil {
		connected(address)
	}
	return s
}

func (n *Network) Handle(path string, handler Handler) error {
	return n.destination.RegisterRequestHandler(path, func(_ string, data, requestID, linkID []byte, remote *identity.Identity, at int64) []byte {
		var result response
		if remote == nil {
			result.Error = "identified RNS link required"
		} else if len(data) > MaxPayload {
			result.Error = "request too large"
		} else {
			var err error
			result.Data, err = handler(PeerID(remote), data)
			if err != nil {
				result.Error = err.Error()
			}
			if len(result.Data) > MaxPayload {
				result.Data = nil
				result.Error = "response too large"
			}
		}
		raw, _ := json.Marshal(result)
		return raw
	}, destination.AllowAll, nil)
}

func (n *Network) Connect(ctx context.Context, address string) error {
	_, err := n.dial(ctx, address)
	return err
}
func (n *Network) dial(ctx context.Context, address string) (*session, error) {
	address, err := ParseAddress(address)
	if err != nil {
		return nil, err
	}
	for {
		n.mu.Lock()
		if s := n.sessions[address]; s != nil && s.link.IsActive() {
			n.mu.Unlock()
			return s, nil
		}
		if waiting := n.dialing[address]; waiting != nil {
			n.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-n.ctx.Done():
				return nil, errors.New("RNS closed")
			case <-waiting:
				continue
			}
		}
		done := make(chan struct{})
		n.dialing[address] = done
		n.mu.Unlock()
		defer func() { n.mu.Lock(); delete(n.dialing, address); close(done); n.mu.Unlock() }()
		break
	}
	target, _ := hex.DecodeString(address)
	if err := n.node.Transport().AwaitPath(ctx, target); err != nil {
		return nil, err
	}
	remote, err := identity.Recall(target)
	if err != nil {
		return nil, err
	}
	dest, err := destination.FromHash(target, remote, destination.Single, n.node.Transport())
	if err != nil {
		return nil, err
	}
	established := make(chan struct{}, 1)
	l := link.NewLink(dest, n.node.Transport(), nil, func(*link.Link) {
		select {
		case established <- struct{}{}:
		default:
		}
	}, nil)
	if err = l.Establish(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		l.Teardown()
		return nil, ctx.Err()
	case <-n.ctx.Done():
		l.Teardown()
		return nil, errors.New("RNS closed")
	case <-established:
	}
	if err = l.Identify(n.identity); err != nil {
		l.Teardown()
		return nil, err
	}
	return n.remember(address, l), nil
}

func (n *Network) Call(ctx context.Context, address, path string, data []byte) ([]byte, error) {
	if len(data) > MaxPayload {
		return nil, errors.New("RNS request too large")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()
	s, err := n.dial(ctx, address)
	if err != nil {
		return nil, err
	}
	select {
	case s.gate <- struct{}{}:
		defer func() { <-s.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	deadline, _ := ctx.Deadline()
	receipt, err := s.link.RequestLimited(path, data, time.Until(deadline), 2*MaxPayload+4096)
	if err != nil {
		return nil, err
	}
	result := make(chan *link.RequestReceipt, 1)
	receipt.SetResponseCallback(func(r *link.RequestReceipt) {
		select {
		case result <- r:
		default:
		}
	})
	receipt.SetFailedCallback(func(r *link.RequestReceipt) {
		select {
		case result <- nil:
		default:
		}
	})
	select {
	case <-ctx.Done():
		s.link.Teardown()
		return nil, ctx.Err()
	case r := <-result:
		if r == nil {
			s.link.Teardown()
			return nil, errors.New("RNS request failed")
		}
		var response response
		if err = json.Unmarshal(r.GetResponse(), &response); err != nil {
			return nil, err
		}
		if response.Error != "" {
			return nil, errors.New(response.Error)
		}
		return response.Data, nil
	}
}

func (n *Network) IsConnected(address string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.sessions[address]
	if s != nil && s.link.IsActive() {
		return true
	}
	for _, l := range n.incoming[address] {
		if l.IsActive() {
			return true
		}
	}
	return false
}
func (n *Network) Disconnect(address string) {
	n.mu.Lock()
	s := n.sessions[address]
	incoming := append([]*link.Link(nil), n.incoming[address]...)
	delete(n.incoming, address)
	n.mu.Unlock()
	if s != nil {
		s.link.Teardown()
	}
	for _, l := range incoming {
		l.Teardown()
	}
}
func (n *Network) Close() {
	n.once.Do(func() {
		n.cancel()
		n.wg.Wait()
		n.mu.Lock()
		var all []*link.Link
		for _, s := range n.sessions {
			all = append(all, s.link)
		}
		for _, links := range n.incoming {
			all = append(all, links...)
		}
		n.mu.Unlock()
		for _, l := range all {
			l.Teardown()
		}
		_ = n.node.Stop()
		activeInstance.Store(false)
	})
}
