package rnsnet

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
)

// The old handler contract is retained in-process; no HTTP socket, DNS request,
// WebSocket or signaling connection is made by this transport.
type authenticatedPeerKey struct{}

func AuthenticatedPeer(r *http.Request) string {
	peer, _ := r.Context().Value(authenticatedPeerKey{}).(string)
	return peer
}

type HTTPTransport struct{ Network *Network }
type apiRequest struct {
	Method string
	URI    string
	Body   []byte
}
type apiResponse struct {
	Status int
	Header http.Header
	Body   []byte
}

func (t HTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "rns" {
		return nil, fmt.Errorf("RNS client refuses scheme %q", req.URL.Scheme)
	}
	address, err := ParseAddress(req.URL.Host)
	if err != nil {
		return nil, err
	}
	var body []byte
	if req.Body != nil {
		defer req.Body.Close()
		body, err = io.ReadAll(io.LimitReader(req.Body, MaxPayload/2+1))
		if err != nil {
			return nil, err
		}
	}
	if len(body) > MaxPayload/2 {
		return nil, fmt.Errorf("API body too large")
	}
	raw, err := json.Marshal(apiRequest{Method: req.Method, URI: req.URL.RequestURI(), Body: body})
	if err != nil {
		return nil, err
	}
	data, err := t.Network.Call(req.Context(), address, "/muninn/v1", raw)
	if err != nil {
		return nil, err
	}
	var response apiResponse
	if err = json.Unmarshal(data, &response); err != nil {
		return nil, err
	}
	if response.Status < 100 || response.Status > 599 {
		return nil, fmt.Errorf("invalid API response")
	}
	return &http.Response{StatusCode: response.Status, Status: fmt.Sprintf("%d %s", response.Status, http.StatusText(response.Status)), Header: response.Header, Body: io.NopCloser(bytes.NewReader(response.Body)), ContentLength: int64(len(response.Body)), Request: req}, nil
}

// authorize binds mutating operations to the authenticated RNS caller.
func (n *Network) ServeHTTP(handler http.Handler, authorize func(string, *http.Request, []byte) error) error {
	return n.Handle("/muninn/v1", func(peer string, raw []byte) ([]byte, error) {
		var request apiRequest
		if err := json.Unmarshal(raw, &request); err != nil {
			return nil, err
		}
		if !strings.HasPrefix(request.URI, "/") || strings.HasPrefix(request.URI, "//") || len(request.URI) > 8192 {
			return nil, fmt.Errorf("invalid API URI")
		}
		req, err := http.NewRequestWithContext(n.ctx, request.Method, "http://rns.local"+request.URI, bytes.NewReader(request.Body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.RemoteAddr = peer
		req = req.WithContext(context.WithValue(req.Context(), authenticatedPeerKey{}, peer))
		if strings.Contains(req.URL.Path, "/signals") || req.URL.Path == "/api/v1/ws" || strings.HasPrefix(req.URL.Path, "/api/v1/mesh/") {
			return nil, fmt.Errorf("signaling and HTTP mesh are disabled over RNS")
		}
		if authorize != nil {
			if err = authorize(peer, req, request.Body); err != nil {
				return nil, err
			}
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		return json.Marshal(apiResponse{Status: recorder.Code, Header: recorder.Header(), Body: recorder.Body.Bytes()})
	})
}
