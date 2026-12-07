package storage

import (
	"context"
	"errors"
	"iter"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// DSNSelector selects the complete effective configuration's DSN for the
// request that creates a stateful MCP session.
type DSNSelector func(context.Context) string

// EventAdapter binds each MCP session to the store selected by its first
// stream. Later requests cannot move that session to another database.
type EventAdapter struct {
	registry  *Registry
	selectDSN DSNSelector

	mu       sync.Mutex
	sessions map[string]Store
}

// NewEventAdapter creates a session-affine event-store adapter.
func NewEventAdapter(registry *Registry, selectDSN DSNSelector) *EventAdapter {
	return &EventAdapter{registry: registry, selectDSN: selectDSN, sessions: make(map[string]Store)}
}

// Open binds sessionID on first use and opens streamID in that store.
func (a *EventAdapter) Open(ctx context.Context, sessionID, streamID string) error {
	a.mu.Lock()
	store := a.sessions[sessionID]
	created := false
	if store == nil {
		if a.registry == nil {
			a.mu.Unlock()
			return errors.New("storage: event adapter has no registry")
		}
		var dsn string
		if a.selectDSN != nil {
			dsn = a.selectDSN(ctx)
		}
		var err error
		store, err = a.registry.Get(ctx, dsn)
		if err != nil {
			a.mu.Unlock()
			return err
		}
		a.sessions[sessionID] = store
		created = true
	}
	a.mu.Unlock()
	if err := store.Open(ctx, sessionID, streamID); err != nil {
		if created {
			a.mu.Lock()
			if a.sessions[sessionID] == store {
				delete(a.sessions, sessionID)
			}
			a.mu.Unlock()
		}
		return err
	}
	return nil
}

// Append writes to the store permanently bound to sessionID.
func (a *EventAdapter) Append(ctx context.Context, sessionID, streamID string, data []byte) error {
	store := a.store(sessionID)
	if store == nil {
		return errors.New("storage: event session is not open")
	}
	return store.Append(ctx, sessionID, streamID, data)
}

// After replays from the store permanently bound to sessionID.
func (a *EventAdapter) After(ctx context.Context, sessionID, streamID string, index int) iter.Seq2[[]byte, error] {
	store := a.store(sessionID)
	if store == nil {
		return func(yield func([]byte, error) bool) {
			yield(nil, errors.New("storage: event session is not open"))
		}
	}
	if index >= 0 && streamID != "" {
		return store.After(ctx, sessionID, streamID, index)
	}
	// A replay of the standalone stream ("") that finds events missing, because the store's size
	// bound pruned them or the stream expired while the session idled, must not fail: go-sdk
	// answers 400 "failed to replay events", and clients such as Cursor then retry the same session
	// forever. A GET without Last-Event-ID (index -1) asks for no specific history. A GET with one
	// that cannot be honored is served as a fresh stream from that point, which the MCP spec allows
	// since replay is optional. Request streams keep the error: their lost response cannot be
	// replaced.
	return func(yield func([]byte, error) bool) {
		for data, err := range store.After(ctx, sessionID, streamID, index) {
			if errors.Is(err, mcp.ErrEventsPurged) {
				// After yields nothing before ErrEventsPurged, so nothing is replayed twice.
				values, err := store.Restart(ctx, sessionID, streamID, index)
				if err != nil {
					yield(nil, err)
					return
				}
				for _, value := range values {
					if !yield(value, nil) {
						return
					}
				}
				return
			}
			if !yield(data, err) {
				return
			}
		}
	}
}

// SessionClosed removes persisted events and releases the session binding.
func (a *EventAdapter) SessionClosed(ctx context.Context, sessionID string) error {
	a.mu.Lock()
	store := a.sessions[sessionID]
	a.mu.Unlock()
	if store == nil {
		return nil
	}
	if err := store.SessionClosed(ctx, sessionID); err != nil {
		return err
	}
	a.mu.Lock()
	if a.sessions[sessionID] == store {
		delete(a.sessions, sessionID)
	}
	a.mu.Unlock()
	return nil
}

func (a *EventAdapter) store(sessionID string) Store {
	a.mu.Lock()
	store := a.sessions[sessionID]
	a.mu.Unlock()
	return store
}
