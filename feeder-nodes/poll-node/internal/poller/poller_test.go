package poller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AkumasCoffin/nswpsn-node/poll-node/internal/protocol"
)

func TestCheckRefusesHostsOffTheAllowlist(t *testing.T) {
	for _, u := range []string{
		"https://example.com/v2/point/1/2/3",
		"http://opendata.adsb.fi/api/v3/lat/1/lon/2/dist/3",
		"https://opendata.adsb.fi:8443/api/v3/lat/1/lon/2/dist/3",
		"https://user:pw@opendata.adsb.fi/api/v3",
		"https://opendata.adsb.fi.evil.example/api",
		"https://opendata.adsb.fi/api/v2/callsign/QFA1",
		"https://opendata.adsb.fi/api/v3/lat/1/lon/2/dist/3?x=1",
		"https://opendata.adsb.fi/api/v3/lat/1/lon/2/dist/3/../../../all",
		"https://api.adsb.lol/v2/point/1/2/3#frag",
		"https://api.adsb.lol/v2/mil",
		"not a url\x00",
	} {
		if _, err := Check(u); err == nil {
			t.Errorf("Check(%q) allowed a request it must refuse", u)
		}
	}
	for _, u := range []string{
		"https://opendata.adsb.fi/api/v3/lat/-33.9/lon/151.2/dist/250",
		"https://api.adsb.lol/v2/point/-33.9/151.2/250",
		"https://OPENDATA.ADSB.FI/api/v3/lat/1/lon/2/dist/3",
	} {
		if _, err := Check(u); err != nil {
			t.Errorf("Check(%q) refused an allowed request: %v", u, err)
		}
	}
}

func TestFetchRefusesWhileSwitchedOff(t *testing.T) {
	p := New("test")
	res := p.Fetch(context.Background(), protocol.PollRequest{URL: "https://opendata.adsb.fi/x"})
	if !res.Refused || !strings.Contains(res.Error, "switched off") {
		t.Fatalf("expected a refusal while disabled, got %+v", res)
	}
}

func TestReserveEnforcesTheGapPerHost(t *testing.T) {
	p := New("test")
	at := time.Unix(1_800_000_000, 0)
	p.now = func() time.Time { return at }
	if err := p.reserve("opendata.adsb.fi"); err != nil {
		t.Fatal(err)
	}
	if err := p.reserve("api.adsb.lol"); err != nil {
		t.Fatalf("a different host must not be held back: %v", err)
	}
	at = at.Add(500 * time.Millisecond)
	if err := p.reserve("opendata.adsb.fi"); err == nil {
		t.Fatal("a second request 500ms later must be refused")
	}
	at = at.Add(600 * time.Millisecond)
	if err := p.reserve("opendata.adsb.fi"); err != nil {
		t.Fatalf("1.1s later it must be allowed: %v", err)
	}
}

// fetchVia runs Fetch against a local test server by pointing the allowlisted
// host at it, so the real allowlist logic still runs.
func fetchVia(t *testing.T, h http.HandlerFunc) protocol.PollResult {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	defer srv.Close()
	p := New("test")
	p.SetEnabled(true)
	tr := srv.Client().Transport.(*http.Transport).Clone()
	addr := strings.TrimPrefix(srv.URL, "https://")
	tr.DialContext = func(ctx context.Context, network, _ string) (netConn, error) {
		return (&dialer{}).DialContext(ctx, network, addr)
	}
	tr.TLSClientConfig.InsecureSkipVerify = true
	p.client.Transport = tr
	return p.Fetch(context.Background(), protocol.PollRequest{URL: "https://opendata.adsb.fi/api/v3/lat/1/lon/2/dist/3"})
}

func TestFetchReturnsTheBodyVerbatim(t *testing.T) {
	res := fetchVia(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"now":1,"aircraft":[]}`))
	})
	if res.Status != 200 || res.Body != `{"now":1,"aircraft":[]}` || res.Error != "" {
		t.Fatalf("unexpected result %+v", res)
	}
}

func TestFetchPassesRateLimitHeadersAndDropsErrorBodies(t *testing.T) {
	res := fetchVia(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "30")
		w.Header().Set("X-Ratelimit-Reset", "56010")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte("<html>slow down</html>"))
	})
	if res.Status != 429 || res.RetryAfter != "30" || res.RateLimitReset != "56010" || res.Body != "" {
		t.Fatalf("unexpected result %+v", res)
	}
}

func TestFetchDoesNotFollowRedirects(t *testing.T) {
	res := fetchVia(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://example.com/", http.StatusFound)
	})
	if res.Status != http.StatusFound || res.Body != "" {
		t.Fatalf("a redirect must come back as-is, not be followed: %+v", res)
	}
}

// The answer goes back in one WebSocket frame and the backend closes an agent
// socket whose frame passes 1 MB, so an oversized body must fail here, as an
// ordinary failed request, and never be sent on.
func TestFetchRefusesABodyOverTheCap(t *testing.T) {
	big := strings.Repeat("a", maxBody+1)
	res := fetchVia(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(big))
	})
	if res.Body != "" || !strings.Contains(res.Error, "discarded") || res.Refused {
		t.Fatalf("want a failure with no body, got status=%d err=%q bodyLen=%d", res.Status, res.Error, len(res.Body))
	}
}

// A body under maxBody can still pass the frame limit once JSON-escaped: every
// '<' becomes \u003c. That must fail like any oversized answer.
func TestFetchRefusesABodyThatGrowsPastTheFrame(t *testing.T) {
	escapey := strings.Repeat("<", maxBody-10)
	res := fetchVia(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(escapey))
	})
	if res.Body != "" || !strings.Contains(res.Error, "encoded") || res.Refused {
		t.Fatalf("want a failure with no body, got status=%d err=%q bodyLen=%d", res.Status, res.Error, len(res.Body))
	}
}
