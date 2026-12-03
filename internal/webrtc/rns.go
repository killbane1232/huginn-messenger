package webrtc

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
	pion "github.com/pion/webrtc/v4"
)

// UseRNS keeps the application's message/chunk protocol and storage callbacks.
// The historical package name remains for compatibility with existing Go code.
func (m *Manager) UseRNS(n *rnsnet.Network) error {
	m.rns = n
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
	m.rnsWG.Add(8)
	for i := 0; i < 8; i++ {
		go func() {
			defer m.rnsWG.Done()
			for {
				select {
				case <-n.Done():
					return
				case job := <-queue:
					job()
				}
			}
		}()
	}
	n.OnPeers(func(peer string) {
		if m.peerConnected != nil {
			enqueue(func() { m.peerConnected(peer) })
		}
	},
		func(peer string) {
			if m.peerDisconnected != nil {
				enqueue(func() { m.peerDisconnected(peer) })
			}
		})
	return n.Handle("/huginn/v1", func(peer string, data []byte) ([]byte, error) {
		var env envelope
		if err := json.Unmarshal(data, &env); err != nil {
			return nil, err
		}
		copyData := append([]byte(nil), data...)
		job := func() { m.onMessage(peer, pion.DataChannelMessage{Data: copyData}, true) }
		// Storage ACKs unblock senders even when expensive work fills the queue.
		if env.Type == MsgTypeChunkStoreAck {
			job()
		} else {
			select {
			case <-n.Done():
				return nil, errors.New("RNS closed")
			case queue <- job:
			default:
				return nil, errors.New("receiver queue full")
			}
		}
		return []byte(`{"accepted":true}`), nil
	})
}

func (m *Manager) ConnectRNS(ctx context.Context, peer string) error {
	if m.rns == nil {
		return errors.New("RNS transport disabled")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return m.rns.Connect(ctx, peer)
}
