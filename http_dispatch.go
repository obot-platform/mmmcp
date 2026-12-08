package mmmcp

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
)

const (
	currentProtocolVersion      = "2026-07-28"
	cancelledNotificationMethod = "notifications/cancelled"
)

type httpDispatcher struct {
	stateless http.Handler
	stateful  http.Handler
}

func (d *httpDispatcher) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if requestIsStateless(r) {
		if isCancelledNotification(r) {
			// Over stateless HTTP, closing a request's response stream cancels it, and this notification names a
			// request this server can't find: it arrived on its own POST, maybe at another replica. Accept and
			// ignore it, as the spec says to, rather than rejecting the notification that go-sdk's client sends.
			w.WriteHeader(http.StatusAccepted)
			return
		}
		d.stateless.ServeHTTP(w, r)
		return
	}
	d.stateful.ServeHTTP(w, r)
}

func requestIsStateless(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	if r.Header.Get("Mcp-Protocol-Version") >= currentProtocolVersion {
		return true
	}
	if r.Header.Get("Mcp-Session-Id") != "" {
		return false
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return false
	}
	r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(body))
	var messages []struct {
		Method string `json:"method"`
		Params struct {
			Meta map[string]any `json:"_meta"`
		} `json:"params"`
	}
	if len(body) > 0 && body[0] == '[' {
		if err := json.Unmarshal(body, &messages); err != nil {
			return false
		}
	} else {
		var message struct {
			Method string `json:"method"`
			Params struct {
				Meta map[string]any `json:"_meta"`
			} `json:"params"`
		}
		if err := json.Unmarshal(body, &message); err != nil {
			return false
		}
		messages = append(messages, message)
	}
	for _, message := range messages {
		if message.Method == "server/discover" {
			return true
		}
		if version, _ := message.Params.Meta["io.modelcontextprotocol/protocolVersion"].(string); version >= currentProtocolVersion {
			return true
		}
	}
	return false
}

// isCancelledNotification reports whether r's body is a single notifications/cancelled. A request whose Mcp-Method
// header names another method is not read: its body is the stateless handler's to validate against the header.
func isCancelledNotification(r *http.Request) bool {
	if method := r.Header.Get("Mcp-Method"); method != "" && method != cancelledNotificationMethod {
		return false
	}
	body, err := io.ReadAll(r.Body)
	r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(body))
	if err != nil {
		return false
	}
	var message struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	return json.Unmarshal(body, &message) == nil && message.ID == nil && message.Method == cancelledNotificationMethod
}
