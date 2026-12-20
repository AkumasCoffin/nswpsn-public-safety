package relay

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGuardOnlyLetsTheReaderScriptsIn(t *testing.T) {
	hit := 0
	h := guard(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hit++ }))
	cases := []struct {
		name   string
		host   string
		header bool
		origin string
		want   int
	}{
		{"reader script", "127.0.0.1:8090", true, "", http.StatusOK},
		{"localhost name", "localhost:8090", true, "", http.StatusOK},
		{"ipv6 loopback", "[::1]:8090", true, "", http.StatusOK},
		{"no relay header", "127.0.0.1:8090", false, "", http.StatusForbidden},
		{"browser origin", "127.0.0.1:8090", true, "https://evil.example", http.StatusForbidden},
		{"rebinding host", "evil.example:8090", true, "", http.StatusForbidden},
	}
	for _, c := range cases {
		hit = 0
		r := httptest.NewRequest(http.MethodPost, "/pager", nil)
		r.Host = c.host
		if c.header {
			r.Header.Set(RelayHeader, "1")
		}
		if c.origin != "" {
			r.Header.Set("Origin", c.origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("%s: status %d, want %d", c.name, w.Code, c.want)
		}
		if (c.want == http.StatusOK) != (hit == 1) {
			t.Errorf("%s: handler hit %d times", c.name, hit)
		}
	}
}
