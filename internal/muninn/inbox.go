package muninn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

var ErrInboxUnsupported = errors.New("inbox watch unsupported")
var ErrInboxSubscribe = errors.New("inbox subscription required")

type InboxRecipient struct {
	Key   string `json:"key"`
	Proof string `json:"proof"`
}
type InboxState struct {
	Cursor  string   `json:"cursor"`
	Changed []string `json:"changed"`
}

// WatchInbox combines presence renewal and reconciliation of push hints.
func (c *Client) WatchInbox(ctx context.Context, cursor string, recipients []InboxRecipient) (InboxState, error) {
	var state InboxState
	body, err := json.Marshal(struct {
		Cursor     string           `json:"cursor"`
		Recipients []InboxRecipient `json:"recipients,omitempty"`
	}{cursor, recipients})
	if err != nil {
		return state, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/inbox/watch", bytes.NewReader(body))
	if err != nil {
		return state, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.do(req)
	if err != nil {
		return state, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotFound, http.StatusMethodNotAllowed:
		return state, ErrInboxUnsupported
	case http.StatusConflict:
		return state, ErrInboxSubscribe
	case http.StatusPreconditionRequired:
		return state, ErrPeerNotFound
	case http.StatusOK:
		err = json.NewDecoder(resp.Body).Decode(&state)
		if err == nil && state.Cursor == "" {
			err = fmt.Errorf("empty inbox cursor")
		}
		return state, err
	default:
		return state, fmt.Errorf("inbox watch: status %d", resp.StatusCode)
	}
}
