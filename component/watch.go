package component

import (
	"context"
	"errors"

	"github.com/obot-platform/mmmcp/config"
)

var (
	// ErrWatchUnsupported means a component cannot provide a list-changed notification stream for the requested
	// families.
	ErrWatchUnsupported = errors.New("component does not support list-changed streams")
)

// ListChangedFamilies is a set of feature families whose list_changed notifications a component sends.
type ListChangedFamilies struct {
	Tools     bool
	Prompts   bool
	Resources bool
}

// WatchHandler receives the events of one list-changed notification stream.
type WatchHandler struct {
	// Acknowledged is called once per established stream with the families the component agreed to notify.
	Acknowledged func(ListChangedFamilies)
	// Changed is called for each list_changed notification.
	Changed func(FeatureFamily)
}

// WatchStream opens one list-changed notification stream and blocks until it ends. It returns ctx.Err() once ctx
// is cancelled, ErrWatchUnsupported, authorization errors (AuthorizationErrors), or the error that ended the stream.
type WatchStream func(ctx context.Context, h WatchHandler) error

// Watcher opens list-changed notification streams to components.
type Watcher interface {
	// NewWatch prepares to watch server for changes to families, authenticating as ctx's request does for as long as
	// the watch is used. protocolVersion is the version a discovery of server negotiated.
	NewWatch(ctx context.Context, server config.Server, protocolVersion string, families ListChangedFamilies) (WatchStream, error)
}

// Has reports whether f contains family.
func (f ListChangedFamilies) Has(family FeatureFamily) bool {
	switch family {
	case FeatureTools:
		return f.Tools
	case FeaturePrompts:
		return f.Prompts
	case FeatureResources:
		return f.Resources
	default:
		return false
	}
}

// Any reports whether f contains any family.
func (f ListChangedFamilies) Any() bool {
	return f.Tools || f.Prompts || f.Resources
}

// Intersect returns the families in both f and other.
func (f ListChangedFamilies) Intersect(other ListChangedFamilies) ListChangedFamilies {
	return ListChangedFamilies{
		Tools:     f.Tools && other.Tools,
		Prompts:   f.Prompts && other.Prompts,
		Resources: f.Resources && other.Resources,
	}
}

// NewWatch forwards to the HTTP factory, the only one that can watch components.
func (f *RoutingFactory) NewWatch(ctx context.Context, server config.Server, protocolVersion string, families ListChangedFamilies) (WatchStream, error) {
	selected, err := f.selected(server)
	if err != nil {
		return nil, err
	}
	watcher, ok := selected.(Watcher)
	if !ok {
		return nil, ErrWatchUnsupported
	}
	return watcher.NewWatch(ctx, server, protocolVersion, families)
}
