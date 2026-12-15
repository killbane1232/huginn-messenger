package muninn

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
)

const (
	minimumResidence = time.Minute
	maxServers       = 17
)

type serverMeasurement struct {
	latency      time.Duration
	healthy      bool
	failures     int
	blockedUntil time.Time
}

type responseLease struct {
	io.ReadCloser
	once    sync.Once
	release func()
	failed  func()
}

func (b *responseLease) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		b.failed()
	}
	return n, err
}
func (b *responseLease) Close() error { err := b.ReadCloser.Close(); b.once.Do(b.release); return err }

// do holds the endpoint lease until the response is consumed and closed. A
// switch drains all ongoing RPCs before publishing another active server.
// Requests are never replayed automatically on a second server.
func (c *Client) do(req *http.Request) (*http.Response, error) {
	c.endpointMu.RLock()
	base, err := url.Parse(c.baseURL)
	if err != nil {
		c.endpointMu.RUnlock()
		return nil, err
	}
	request := req.Clone(req.Context())
	u := *req.URL
	u.Scheme = base.Scheme
	u.Host = base.Host
	request.URL = &u
	endpoint := c.baseURL
	response, err := c.httpClient.Do(request)
	if err != nil {
		c.observe(endpoint, req.Context(), true)
		c.endpointMu.RUnlock()
		return nil, err
	}
	c.observe(endpoint, req.Context(), response.StatusCode >= 500 || response.StatusCode == 429 || response.StatusCode >= 300 && response.StatusCode < 400)
	var failed sync.Once
	response.Body = &responseLease{ReadCloser: response.Body, release: c.endpointMu.RUnlock, failed: func() { failed.Do(func() { c.observe(endpoint, req.Context(), true) }) }}
	return response, nil
}

func canonicalServer(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(raw, "rns://") {
		return "", fmt.Errorf("Muninn requires an rns:// destination")
	}
	address, err := rnsnet.ParseAddress(raw)
	if err != nil {
		return "", err
	}
	return "rns://" + address, nil
}

// NormalizeServers validates the complete configured list before any network
// traffic or persistence, and rejects overflow instead of dropping servers.
func NormalizeServers(addresses []string) ([]string, error) {
	result := []string{}
	seen := map[string]bool{}
	for _, raw := range addresses {
		address, err := canonicalServer(raw)
		if err != nil {
			return nil, err
		}
		if !seen[address] {
			result = append(result, address)
			seen[address] = true
		}
	}
	if len(result) > maxServers {
		return nil, fmt.Errorf("at most %d Muninn servers are supported", maxServers)
	}
	return result, nil
}

// SetServers accepts only configured/remembered addresses; remote responses do
// not silently expand the list of servers eligible to receive client traffic.
func (c *Client) SetServers(addresses []string) {
	current := c.BaseURL()
	known := []string{current}
	seen := map[string]bool{current: true}
	for _, raw := range addresses {
		address, err := canonicalServer(raw)
		if err == nil && !seen[address] && len(known) < maxServers {
			known = append(known, address)
			seen[address] = true
		}
	}
	c.selectionMu.Lock()
	c.servers = known
	for _, address := range known {
		if c.measurements[address] == nil {
			c.measurements[address] = &serverMeasurement{}
		}
	}
	c.selectionMu.Unlock()
}
func (c *Client) Servers() []string {
	c.selectionMu.Lock()
	defer c.selectionMu.Unlock()
	return append([]string(nil), c.servers...)
}
func (c *Client) OtherServers() []string { return withoutServer(c.Servers(), c.BaseURL()) }
func withoutServer(addresses []string, selected string) []string {
	result := []string{}
	for _, address := range addresses {
		if address != selected && len(result) < 16 {
			result = append(result, address)
		}
	}
	return result
}
func (c *Client) observe(endpoint string, ctx context.Context, failed bool) {
	if ctx.Err() != nil {
		return
	}
	c.selectionMu.Lock()
	measurement := c.measurements[endpoint]
	if measurement == nil {
		measurement = &serverMeasurement{}
		c.measurements[endpoint] = measurement
	}
	if failed {
		measurement.failures++
	} else {
		measurement.failures = 0
	}
	c.selectionMu.Unlock()
}
func (c *Client) NeedsSelection() bool {
	current := c.BaseURL()
	c.selectionMu.Lock()
	defer c.selectionMu.Unlock()
	m := c.measurements[current]
	return m != nil && m.failures >= 2
}

// SelectFastest probes health only. Business requests always use one active
// endpoint; slower healthy alternatives are retained for a later failover.
func (c *Client) SelectFastest(ctx context.Context) (bool, error) {
	return c.selectFastest(ctx, false)
}

// SelectAfterDisconnect bypasses the residence threshold when inbox reconciliation fails.
func (c *Client) SelectAfterDisconnect(ctx context.Context) (bool, error) {
	return c.selectFastest(ctx, true)
}

func (c *Client) selectFastest(ctx context.Context, disconnected bool) (bool, error) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	addresses := c.Servers()
	if len(addresses) < 2 {
		return false, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	type result struct {
		address string
		latency time.Duration
		err     error
	}
	results := make(chan result, len(addresses))
	for _, address := range addresses {
		go func(address string) {
			latency, err := c.probe(probeCtx, address)
			results <- result{address, latency, err}
		}(address)
	}
	observations := map[string]result{}
	for range addresses {
		select {
		case result := <-results:
			observations[result.address] = result
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	current := c.BaseURL()
	c.selectionMu.Lock()
	now := time.Now()
	best := ""
	var bestLatency time.Duration
	for _, address := range addresses {
		observation := observations[address]
		m := c.measurements[address]
		m.healthy = observation.err == nil
		if !m.healthy || now.Before(m.blockedUntil) || address == current && (m.failures >= 2 || disconnected && m.failures > 0) {
			continue
		}
		if m.latency == 0 || disconnected {
			m.latency = observation.latency
		} else {
			m.latency = (m.latency*7 + observation.latency*3) / 10
		}
		if best == "" || m.latency < bestLatency {
			best = address
			bestLatency = m.latency
		}
	}
	old := c.measurements[current]
	initial := c.lastSelection.IsZero()
	c.lastSelection = now
	if best == "" || best == current {
		c.selectionMu.Unlock()
		return false, nil
	}
	failed := disconnected || !old.healthy || old.failures >= 2
	if !failed && !initial && (now.Sub(c.lastSwitch) < minimumResidence || old.latency-bestLatency < 10*time.Millisecond || bestLatency*5 > old.latency*4) {
		c.selectionMu.Unlock()
		return false, nil
	}
	c.selectionMu.Unlock()
	if err := c.switchServer(ctx, best); err != nil {
		c.selectionMu.Lock()
		c.measurements[best].blockedUntil = time.Now().Add(time.Minute)
		c.selectionMu.Unlock()
		return false, err
	}
	return true, nil
}

func (c *Client) probe(ctx context.Context, address string) (time.Duration, error) {
	var total time.Duration
	for i := 0; i < 2; i++ {
		attempt, stop := context.WithCancel(ctx)
		req, err := http.NewRequestWithContext(attempt, http.MethodGet, address+"/health", nil)
		if err != nil {
			stop()
			return 0, err
		}
		start := time.Now()
		resp, err := c.httpClient.Do(req)
		if err != nil {
			stop()
			return 0, err
		}
		var health struct {
			Status string `json:"status"`
		}
		err = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&health)
		resp.Body.Close()
		elapsed := time.Since(start)
		stop()
		if err != nil || resp.StatusCode != 200 || health.Status != "ok" {
			return 0, fmt.Errorf("Muninn health check failed")
		}
		total += elapsed
	}
	return total / 2, nil
}

func (c *Client) rememberRegistration(req *RegisterRequest) {
	copy := *req
	copy.MuninnServers = append([]string(nil), req.MuninnServers...)
	if req.Fake != nil {
		fake := *req.Fake
		copy.Fake = &fake
	}
	c.registrationMu.Lock()
	c.registrations[req.ID] = copy
	c.registrationMu.Unlock()
}

func (c *Client) switchServer(ctx context.Context, address string) error {
	c.endpointMu.Lock()
	defer c.endpointMu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if address == c.baseURL {
		return nil
	}
	// Pinned clients bypass this client's lease while the transition is exclusive.
	next := NewClient(address)
	next.httpClient = c.httpClient
	c.registrationMu.Lock()
	registrations := make([]RegisterRequest, 0, len(c.registrations))
	for _, req := range c.registrations {
		registrations = append(registrations, req)
	}
	c.registrationMu.Unlock()
	sort.Slice(registrations, func(i, j int) bool { return registrations[i].ID < registrations[j].ID })
	transition, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	for _, req := range registrations {
		// The signature covers all fields, including the original server list.
		if err := next.Register(transition, &req); err != nil {
			// Keep the old registration intact. Prepared records expire by TTL;
			// a failed switch never removes data from either server.
			return fmt.Errorf("prepare Muninn %s: %w", address, err)
		}
	}
	c.baseURL = address
	c.selectionMu.Lock()
	c.lastSwitch = time.Now()
	c.measurements[address].failures = 0
	c.selectionMu.Unlock()
	return nil
}
