package component

import (
	"fmt"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// maxResponseExcerpt bounds how much of an upstream response body is repeated to clients.
	maxResponseExcerpt = 512
)

// UnavailableError reports a component that could not be reached during
// discovery. StatusCode is zero when no HTTP response was received, and Detail
// is an excerpt of the upstream response body.
type UnavailableError struct {
	Component  string
	StatusCode int
	Detail     string
}

// Error omits Detail: errors reach clients as JSON-RPC messages, and upstream bodies can reveal internal
// addresses. Hosts that trust Detail can show it through Options.UnavailableResponse.
func (e *UnavailableError) Error() string {
	if e.StatusCode == 0 {
		return fmt.Sprintf("component %q unavailable: connection failed", e.Component)
	}
	if text := http.StatusText(e.StatusCode); text != "" {
		return fmt.Sprintf("component %q unavailable: %d %s", e.Component, e.StatusCode, text)
	}
	return fmt.Sprintf("component %q unavailable: status code %d", e.Component, e.StatusCode)
}

// ResponseExcerpt returns body as a single trimmed line of at most 512 bytes.
func ResponseExcerpt(body []byte) string {
	// Map first: invalid bytes become 3-byte replacement runes, which must count toward the bound.
	line := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, string(body))
	if len(line) > maxResponseExcerpt {
		cut := maxResponseExcerpt
		for cut > 0 && !utf8.RuneStart(line[cut]) {
			cut--
		}
		line = line[:cut]
	}
	return strings.TrimSpace(line)
}
