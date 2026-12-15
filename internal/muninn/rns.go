package muninn

import (
	"net/http"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
)

// UseRNS must be called before starting client workers.
func (c *Client) UseRNS(n rnsnet.Caller) {
	c.httpClient = &http.Client{Transport: rnsnet.HTTPTransport{Network: n}, Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
