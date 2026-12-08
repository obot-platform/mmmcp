package http

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
	"golang.org/x/oauth2"
)

const (
	// listenProtocolVersion is the first protocol version with subscriptions/listen. Older components notify on
	// a session's standalone stream instead.
	listenProtocolVersion = "2026-07-28"
	// maxListenEventSize bounds one event a component sends on a notification stream.
	maxListenEventSize = 10 << 20
)

var (
	// errStreamEnded means the component ended a notification stream gracefully.
	errStreamEnded = errors.New("component ended the notification stream")
	// listenRequestIDs numbers listen requests, so a stream's messages can be told from any other subscription's.
	listenRequestIDs atomic.Int64
)

// watchTransport marks every request of a watch stream with its headers, and shows every response to observe.
type watchTransport struct {
	base    http.RoundTripper
	headers map[string]string
	observe func(*http.Request, *http.Response)
}

// listenMessage is any JSON-RPC message on a listen stream.
type listenMessage struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params struct {
		Meta          map[string]json.RawMessage    `json:"_meta"`
		Notifications mcp.NotificationSubscriptions `json:"notifications"`
	} `json:"params"`
	Error *jsonrpc.Error `json:"error"`
}

func (t watchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if len(t.headers) > 0 {
		req = req.Clone(req.Context())
		for name, value := range t.headers {
			req.Header.Set(name, value)
		}
	}
	resp, err := t.base.RoundTrip(req)
	if err == nil && t.observe != nil {
		t.observe(req, resp)
	}
	return resp, err
}

// NewWatch implements component.Watcher. The OAuth handler is resolved once, from ctx's request, so a long-lived
// watch keeps authenticating after that request's credentials expire, as a pooled runtime does.
func (f *Factory) NewWatch(ctx context.Context, server config.Server, protocolVersion string, families component.ListChangedFamilies) (component.WatchStream, error) {
	if server.URL == "" || !families.Any() {
		return nil, component.ErrWatchUnsupported
	}
	oauthHandler, err := f.oauthHandler(ctx, server)
	if err != nil {
		return nil, err
	}
	if protocolVersion >= listenProtocolVersion {
		return func(ctx context.Context, h component.WatchHandler) error {
			return f.listen(ctx, server, protocolVersion, families, oauthHandler, h)
		}, nil
	}
	return func(ctx context.Context, h component.WatchHandler) error {
		return f.watchStandalone(ctx, server, families, oauthHandler, h)
	}, nil
}

// listen sends one subscriptions/listen request itself, because go-sdk neither reports what a component
// acknowledged nor reconnects a dropped listen stream, and reads the stream until it ends.
func (f *Factory) listen(ctx context.Context, server config.Server, protocolVersion string, families component.ListChangedFamilies, oauthHandler auth.OAuthHandler, h component.WatchHandler) error {
	id := listenRequestIDs.Add(1)
	clientInfo := f.clientInfo(ctx)
	if clientInfo == nil {
		clientInfo = &mcp.Implementation{Name: "mmmcp", Version: "dev"}
	}
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "subscriptions/listen",
		"params": &mcp.SubscriptionsListenParams{
			Meta: mcp.Meta{
				mcp.MetaKeyProtocolVersion:    protocolVersion,
				mcp.MetaKeyClientInfo:         clientInfo,
				mcp.MetaKeyClientCapabilities: map[string]any{},
			},
			Notifications: &mcp.NotificationSubscriptions{
				ToolsListChanged:     families.Tools,
				PromptsListChanged:   families.Prompts,
				ResourcesListChanged: families.Resources,
			},
		},
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(component.WithoutValues(ctx), http.MethodPost, server.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", protocolVersion)
	req.Header.Set("Mcp-Method", "subscriptions/listen")
	if err := setAuthorization(ctx, req, oauthHandler); err != nil {
		return err
	}

	client := clientWithHeaders(f.HTTPClient, server.Headers, server.PassthroughHeaders)
	client.Transport = watchTransport{base: client.Transport, headers: f.WatchHeaders}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		if err := authorizationErrorFromResponse(resp, server); len(component.AuthorizationErrors(err)) > 0 {
			return err
		}
		return &AuthorizationError{Component: server.Name, URL: server.URL, StatusCode: resp.StatusCode}
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed:
		return component.ErrWatchUnsupported
	case resp.StatusCode/100 == 2 && mediaType == "text/event-stream":
		return readListenStream(resp.Body, strconv.FormatInt(id, 10), families, h)
	case mediaType == "application/json":
		var msg listenMessage
		if err := json.NewDecoder(io.LimitReader(resp.Body, maxListenEventSize)).Decode(&msg); err == nil && msg.Error != nil {
			if msg.Error.Code == jsonrpc.CodeMethodNotFound {
				return component.ErrWatchUnsupported
			}
			return fmt.Errorf("component %q subscriptions/listen: %w", server.Name, msg.Error)
		}
	}
	return fmt.Errorf("component %q subscriptions/listen: unexpected response: %s", server.Name, resp.Status)
}

// setAuthorization authorizes req with oauthHandler's token, as go-sdk authorizes its own requests: a token source
// that has lost its grant sends none, so the component's challenge reaches the caller.
func setAuthorization(ctx context.Context, req *http.Request, oauthHandler auth.OAuthHandler) error {
	source, err := oauthHandler.TokenSource(ctx)
	if err != nil || source == nil {
		return err
	}
	token, err := source.Token()
	if retrieveErr, ok := errors.AsType[*oauth2.RetrieveError](err); ok && retrieveErr.ErrorCode == "invalid_grant" {
		return nil
	}
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token.AccessToken)
	return nil
}

// readListenStream reads a listen stream's server-sent events until it ends. Only the acknowledgement and the
// list_changed notifications of subscription id are acted on.
func readListenStream(body io.Reader, id string, requested component.ListChangedFamilies, h component.WatchHandler) error {
	reader := bufio.NewReader(body)
	acknowledged := false
	for {
		data, err := readEvent(reader)
		if err != nil {
			return err
		}
		if data == nil {
			continue
		}
		var msg listenMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			return fmt.Errorf("listen stream: %w", err)
		}
		if string(bytes.TrimSpace(msg.ID)) == id {
			return errStreamEnded
		}
		if string(bytes.TrimSpace(msg.Params.Meta[mcp.MetaKeySubscriptionID])) != id {
			continue
		}
		if !acknowledged {
			if msg.Method != "notifications/subscriptions/acknowledged" {
				return fmt.Errorf("listen stream: got %q before the acknowledgement", msg.Method)
			}
			acked := requested.Intersect(component.ListChangedFamilies{
				Tools:     msg.Params.Notifications.ToolsListChanged,
				Prompts:   msg.Params.Notifications.PromptsListChanged,
				Resources: msg.Params.Notifications.ResourcesListChanged,
			})
			if !acked.Any() {
				return component.ErrWatchUnsupported
			}
			acknowledged = true
			h.Acknowledged(acked)
			continue
		}
		family, ok := strings.CutSuffix(strings.TrimPrefix(msg.Method, "notifications/"), "/list_changed")
		if ok && requested.Has(component.FeatureFamily(family)) {
			h.Changed(component.FeatureFamily(family))
		}
	}
}

// readEvent reads one server-sent event and returns its data, or nil for an event that isn't a message.
func readEvent(reader *bufio.Reader) ([]byte, error) {
	var (
		event string
		data  []byte
		size  int
	)
	for {
		line, err := readLine(reader, maxListenEventSize-size)
		if err != nil {
			return nil, err
		}
		size += len(line)
		switch {
		case len(line) == 0:
			if event != "" && event != "message" {
				return nil, nil
			}
			return data, nil
		case line[0] == ':':
			// A comment, which keeps the stream alive.
		default:
			field, value, _ := bytes.Cut(line, []byte(":"))
			value = bytes.TrimPrefix(value, []byte(" "))
			switch string(field) {
			case "event":
				event = string(value)
			case "data":
				if data != nil {
					data = append(data, '\n')
				}
				data = append(data, value...)
			}
		}
	}
}

// readLine reads one line, without its line ending, failing once it is longer than limit.
func readLine(reader *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		if len(line)+len(chunk) > limit {
			return nil, fmt.Errorf("listen stream: event larger than %d bytes", maxListenEventSize)
		}
		line = append(line, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return bytes.TrimRight(line, "\r\n"), nil
	}
}

// watchStandalone watches a component older than listenProtocolVersion on a session's standalone stream, which
// go-sdk reconnects and resumes by itself. Those protocols acknowledge nothing, so the families the component
// declared stand in for an acknowledgement once the stream opens.
func (f *Factory) watchStandalone(ctx context.Context, server config.Server, families component.ListChangedFamilies, oauthHandler auth.OAuthHandler, h component.WatchHandler) error {
	opened := make(chan error, 1)
	var once sync.Once
	observe := func(req *http.Request, resp *http.Response) {
		if req.Method != http.MethodGet {
			return
		}
		mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
		switch {
		case resp.StatusCode/100 == 2 && mediaType == "text/event-stream":
			once.Do(func() { opened <- nil })
		case resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode/100 == 2:
			// go-sdk skips a standalone stream the component refuses without failing the session.
			once.Do(func() { opened <- component.ErrWatchUnsupported })
		}
	}
	session, err := f.connectWith(ctx, server, true, component.Callbacks{
		Component: server.Name,
		ListChanged: func(_ context.Context, family component.FeatureFamily) {
			if families.Has(family) {
				h.Changed(family)
			}
		},
	}, oauthHandler, observe)
	if err != nil {
		return err
	}
	defer session.Close()

	done := component.SessionDone(session)
	select {
	case err := <-opened:
		if err != nil {
			return err
		}
	case <-done:
		return errStreamEnded
	case <-ctx.Done():
		return ctx.Err()
	}
	h.Acknowledged(families)
	select {
	case <-done:
		return errStreamEnded
	case <-ctx.Done():
		return ctx.Err()
	}
}
