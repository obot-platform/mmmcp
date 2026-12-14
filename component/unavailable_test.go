package component

import (
	"strings"
	"testing"
)

func TestUnavailableErrorMessage(t *testing.T) {
	tests := []struct {
		name string
		err  *UnavailableError
		want string
	}{
		{
			name: "detail is never included",
			err:  &UnavailableError{Component: "deepwiki", StatusCode: 503, Detail: `tunnel "dev" is not connected`},
			want: `component "deepwiki" unavailable: 503 Service Unavailable`,
		},
		{
			name: "status only",
			err:  &UnavailableError{Component: "x", StatusCode: 502},
			want: `component "x" unavailable: 502 Bad Gateway`,
		},
		{
			name: "nonstandard status",
			err:  &UnavailableError{Component: "x", StatusCode: 530},
			want: `component "x" unavailable: status code 530`,
		},
		{
			name: "no response",
			err:  &UnavailableError{Component: "x"},
			want: `component "x" unavailable: connection failed`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Errorf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestResponseExcerpt(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "control characters",
			body: "a\r\nb\tc",
			want: "a  b c",
		},
		{
			name: "trimmed",
			body: "  hi \n",
			want: "hi",
		},
		{
			name: "bounded",
			body: strings.Repeat("x", 600),
			want: strings.Repeat("x", 512),
		},
		{
			name: "invalid utf8 stays bounded",
			body: strings.Repeat("\xff", 600),
			want: strings.Repeat("\ufffd", 170),
		},
		{
			name: "utf8 boundary",
			body: strings.Repeat("x", 511) + "é",
			want: strings.Repeat("x", 511),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ResponseExcerpt([]byte(tt.body)); got != tt.want {
				t.Errorf("ResponseExcerpt() = %q, want %q", got, tt.want)
			}
		})
	}
}
