package messenger

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/muninn"
)

func (m *Messenger) wakeRNS() {
	select {
	case m.rnsWake <- struct{}{}:
	default:
	}
}

func (m *Messenger) inboxRecipients() ([]muninn.InboxRecipient, error) {
	account := m.account()
	groups, err := m.store.GetGroupChats()
	if err != nil {
		return nil, err
	}
	sign := func(key string, private ed25519.PrivateKey) muninn.InboxRecipient {
		proof := ed25519.Sign(private, []byte("huginn/inbox/v1\n"+m.ID+"\n"+key))
		return muninn.InboxRecipient{Key: key, Proof: base64.StdEncoding.EncodeToString(proof)}
	}
	recipients := []muninn.InboxRecipient{sign(account.Key, account.signPrivate)}
	for _, group := range groups {
		key, err := base64.StdEncoding.DecodeString(group.SignPrivate)
		if err != nil || len(key) != ed25519.PrivateKeySize {
			log.Printf("skipping group %q: invalid signing key; request a fresh invitation", group.UID)
			continue
		}
		recipients = append(recipients, sign(group.UID+":"+group.SignPublic, key))
	}
	sort.Slice(recipients, func(i, j int) bool { return recipients[i].Key < recipients[j].Key })
	return recipients, nil
}

// One worker owns registration, health and inbox reconciliation in RNS mode.
// The 15s safety interval remains: a dropped hint never extends the old polling
// delay. Unchanged recipients cost no directory queries, regardless of groups.
func (m *Messenger) rnsInboxLoop() {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var server, cursor, recipientSet string
	var unsupportedUntil, lastSweep time.Time
	delay := peerHeartbeatInterval
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-timer.C:
		case result := <-m.rnsScanResults:
			if result.server == server && result.recipients == recipientSet && result.ok {
				cursor = result.cursor
				if result.sweep {
					lastSweep = time.Now()
				}
			}
			continue // Never turn successful idle scans into a heartbeat loop.
		case <-m.rnsWake:
		}
		timer.Stop()
		if m.ctx.Err() != nil {
			return
		}
		address := m.muninnClient.BaseURL()
		m.rnsInboxServer.Store(address)
		if address != server {
			server, cursor, recipientSet = address, "", ""
			unsupportedUntil = time.Time{}
		}
		err := m.reconcileRNSInbox(&cursor, &recipientSet, &unsupportedUntil, &lastSweep)
		m.setRNSConnected(err == nil)
		if err != nil {
			log.Printf("RNS inbox: %v", err)
			if m.selectMuninnAfterDisconnect() && delay == peerHeartbeatInterval {
				// Try one immediate reconciliation after failover. If both
				// directories fail, retain the normal outage backoff.
				m.wakeRNS()
			}
			cursor, recipientSet = "", ""
			// Bound traffic during an outage. A network-change event bypasses the
			// wait, while successful recovery restores the normal safety cadence.
			if delay < time.Minute {
				delay *= 2
			}
			if delay > time.Minute {
				delay = time.Minute
			}
		} else {
			delay = peerHeartbeatInterval
		}
		timer.Reset(delay)
	}
}

func (m *Messenger) reconcileRNSInbox(cursor, recipientSet *string, unsupportedUntil, lastSweep *time.Time) error {
	if err := m.EnsureRegistered(); err != nil {
		return err
	}
	recipients, err := m.inboxRecipients()
	if err != nil {
		return err
	}
	var keys []string
	for _, recipient := range recipients {
		keys = append(keys, recipient.Key)
	}
	set := strings.Join(keys, "\n")
	if time.Now().Before(*unsupportedUntil) {
		if err := m.muninnClient.Heartbeat(m.ctx, m.ID, peerTTLSeconds); err != nil {
			if errors.Is(err, muninn.ErrPeerNotFound) {
				return m.Register()
			}
			return err
		}
		m.setRNSConnected(true)
		job := rnsInboxScan{server: m.muninnClient.BaseURL(), keys: keys, sweep: true}
		m.scheduleRNSInboxScan(job)
		return nil
	}
	var subscription []muninn.InboxRecipient
	if *recipientSet != set || *cursor == "" {
		subscription = recipients
	}
	state, err := m.muninnClient.WatchInbox(m.ctx, *cursor, subscription)
	if errors.Is(err, muninn.ErrPeerNotFound) {
		if err = m.Register(); err != nil {
			return err
		}
		state, err = m.muninnClient.WatchInbox(m.ctx, "", recipients)
	} else if errors.Is(err, muninn.ErrInboxSubscribe) {
		state, err = m.muninnClient.WatchInbox(m.ctx, "", recipients)
	}
	if errors.Is(err, muninn.ErrInboxUnsupported) {
		*unsupportedUntil = time.Now().Add(5 * time.Minute)
		return m.reconcileRNSInbox(cursor, recipientSet, unsupportedUntil, lastSweep)
	}
	if err != nil {
		return err
	}
	m.setRNSConnected(true)
	*recipientSet = set
	changed := make(map[string]bool)
	for _, key := range state.Changed {
		changed[key] = true
	}
	job := rnsInboxScan{
		server: m.muninnClient.BaseURL(), recipients: set, cursor: state.Cursor,
		keys: keys, changed: changed, sweep: time.Since(*lastSweep) >= 5*time.Minute,
	}
	if m.scheduleRNSInboxScan(job) {
		// Synchronous path is used by callers without a running worker.
		*cursor = state.Cursor
		if job.sweep {
			*lastSweep = time.Now()
		}
	}
	return nil
}

// Metadata retrieval/decryption can take minutes on a slow mesh. Keep it off
// the presence worker so a large inbox cannot expire the device's registration.
type rnsInboxScan struct {
	server, recipients, cursor string
	keys                       []string
	changed                    map[string]bool
	sweep, ok                  bool
}

func (m *Messenger) scanRNSInbox(job rnsInboxScan) bool {
	ok := true
	for _, key := range job.keys {
		if m.ctx.Err() != nil {
			return false
		}
		if job.changed[key] || job.sweep {
			if !m.checkRecipientMessages(key) {
				ok = false
			}
		} else {
			m.retryFailedChunks(key)
		}
	}
	return ok
}

func (m *Messenger) scheduleRNSInboxScan(job rnsInboxScan) bool {
	if m.rnsScanJobs == nil {
		return m.scanRNSInbox(job)
	}
	// A bounded queue coalesces bursts. Unscheduled revisions remain dirty on
	// Muninn and are offered again; only completed scans can advance the cursor.
	select {
	case m.rnsScanJobs <- job:
	default:
	}
	return false
}

func (m *Messenger) rnsInboxScanLoop() {
	for {
		select {
		case <-m.ctx.Done():
			return
		case job := <-m.rnsScanJobs:
			job.ok = m.scanRNSInbox(job)
			select {
			case <-m.rnsScanResults:
			default:
			}
			select {
			case m.rnsScanResults <- job:
			case <-m.ctx.Done():
				return
			}
		}
	}
}
