package muninn

import (
	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
	"net/http"
	"time"
)

// UseRNS must be called before starting client workers.
func (c *Client) UseRNS(n *rnsnet.Network) {
	c.httpClient = &http.Client{Transport: rnsnet.HTTPTransport{Network: n}, Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
