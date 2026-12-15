package transport

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/protocol"
)

func (m *Manager) listen() error {
	n := m.network
	// Keep network receive callbacks nonblocking, and do not enqueue a job
	// into the same application pool from one of that pool's workers.
	queue := make(chan func(), 128)
	enqueue := func(job func()) {
		select {
		case <-n.Done():
		case queue <- job:
		default:
		}
	}
	// Sender RPCs are sequential, but eight concurrent receivers could run a
	// replication chunk before the manifest creating its transfer state.
	// Preserve order on a separate worker without stalling storage requests.
	replication := make(chan func(), 128)
	worker := func(jobs <-chan func()) {
		defer m.workers.Done()
		for {
			select {
			case <-n.Done():
				return
			case job := <-jobs:
				job()
			}
		}
	}
	m.workers.Add(9)
	go worker(replication)
	for range 8 {
		go worker(queue)
	}
	n.OnPeers(func(peer string) {
		if m.PeerConnected != nil {
			enqueue(func() { m.PeerConnected(peer) })
		}
	},
		func(peer string) {
			if m.PeerDisconnected != nil {
				enqueue(func() { m.PeerDisconnected(peer) })
			}
		})
	return n.Handle(protocol.Path, func(peer string, data []byte) ([]byte, error) {
		var env protocol.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			return nil, err
		}
		// Unmarshal has already copied the payload into json.RawMessage.
		job := func() { m.onMessage(peer, env) }
		// Storage ACKs unblock senders even when expensive work fills the queue.
		jobs := queue
		switch env.Type {
		case protocol.MsgTypeReloginResponse, protocol.MsgTypeReloginChunk, protocol.MsgTypeStateSyncManifest, protocol.MsgTypeStateSyncChunk:
			jobs = replication
		}
		if env.Type == protocol.MsgTypeChunkStoreAck {
			job()
		} else {
			select {
			case <-n.Done():
				return nil, errors.New("RNS closed")
			case jobs <- job:
			default:
				return nil, errors.New("receiver queue full")
			}
		}
		return []byte(`{"accepted":true}`), nil
	})
}

func (m *Manager) Connect(ctx context.Context, peer string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return m.network.Connect(ctx, peer)
}
