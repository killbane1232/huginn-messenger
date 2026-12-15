// Package rnstest supplies in-process RNS destinations for tests that require
// several clients. The native Reticulum runtime permits one endpoint per process.
package rnstest

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
)

var (
	mu          sync.Mutex
	endpoints   = map[string]*Endpoint{}
	directories = map[string]http.Handler{}
)

type Server struct {
	URL     string
	address string
}

func NewServer(h http.Handler) *Server {
	// Use a full destination so parallel tests have distinct directories.
	u := uuid.New()
	id := fmt.Sprintf("%x", u[:])
	mu.Lock()
	directories[id] = h
	mu.Unlock()
	return &Server{"rns://" + id, id}
}
func (s *Server) Close() {
	mu.Lock()
	delete(directories, s.address)
	mu.Unlock()
}

// Directory uses the production RPC codec and an in-process handler.
type Directory struct{}

func (Directory) Call(ctx context.Context, address, path string, data []byte) ([]byte, error) {
	return callDirectory(ctx, "test", address, path, data)
}

func callDirectory(ctx context.Context, peer, address, path string, data []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mu.Lock()
	h := directories[address]
	mu.Unlock()
	if path != "/muninn/v1" || h == nil {
		return nil, errors.New("directory offline")
	}
	return rnsnet.APIHandler(ctx, h, nil)(peer, data)
}

type Endpoint struct {
	id                      string
	done                    chan struct{}
	peers                   map[string]*Endpoint
	routes                  map[string]rnsnet.Handler
	connected, disconnected func(string)
}

func NewEndpoint(seed string) *Endpoint {
	hash := sha256.Sum256([]byte(seed))
	id := fmt.Sprintf("%x", hash[:16])
	return NamedEndpoint(id)
}

func NamedEndpoint(id string) *Endpoint {
	e := &Endpoint{id: id, done: make(chan struct{}), peers: map[string]*Endpoint{}, routes: map[string]rnsnet.Handler{}}
	mu.Lock()
	endpoints[id] = e
	mu.Unlock()
	return e
}
func (e *Endpoint) Done() <-chan struct{}               { return e.done }
func (e *Endpoint) Address() string                     { return e.id }
func (e *Endpoint) OnNotification(func(string, []byte)) {}
func (e *Endpoint) OnPeers(up, down func(string)) {
	mu.Lock()
	defer mu.Unlock()
	e.connected, e.disconnected = up, down
}
func (e *Endpoint) Handle(path string, h rnsnet.Handler) error {
	mu.Lock()
	defer mu.Unlock()
	e.routes[path] = h
	return nil
}
func (e *Endpoint) Connect(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	mu.Lock()
	other := endpoints[id]
	if other == nil || endpoints[e.id] != e {
		mu.Unlock()
		return errors.New("peer offline")
	}
	if e.peers[id] == other {
		mu.Unlock()
		return nil
	}
	e.peers[id] = other
	other.peers[e.id] = e
	local, remote := e.connected, other.connected
	mu.Unlock()
	if local != nil {
		local(id)
	}
	if remote != nil {
		remote(e.id)
	}
	return nil
}
func (e *Endpoint) IsConnected(id string) bool {
	mu.Lock()
	defer mu.Unlock()
	return e.peers[id] != nil
}
func (e *Endpoint) Disconnect(id string) {
	mu.Lock()
	other := e.peers[id]
	if other == nil {
		mu.Unlock()
		return
	}
	delete(e.peers, id)
	delete(other.peers, e.id)
	local, remote := e.disconnected, other.disconnected
	mu.Unlock()
	if local != nil {
		local(id)
	}
	if remote != nil {
		remote(e.id)
	}
}
func (e *Endpoint) Close() {
	mu.Lock()
	if endpoints[e.id] != e {
		mu.Unlock()
		return
	}
	close(e.done)
	delete(endpoints, e.id)
	var peers []string
	for id := range e.peers {
		peers = append(peers, id)
	}
	mu.Unlock()
	for _, id := range peers {
		e.Disconnect(id)
	}
}
func (e *Endpoint) Call(ctx context.Context, id, path string, data []byte) ([]byte, error) {
	if path == "/muninn/v1" {
		return callDirectory(ctx, e.id, id, path, data)
	}
	if err := e.Connect(ctx, id); err != nil {
		return nil, err
	}
	mu.Lock()
	var h rnsnet.Handler
	if other := e.peers[id]; other != nil {
		h = other.routes[path]
	}
	mu.Unlock()
	if h == nil {
		return nil, errors.New("no route")
	}
	return h(e.id, data)
}
