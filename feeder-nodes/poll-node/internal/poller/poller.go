// Package poller makes the one-off HTTP requests the backend asks a poll node
// for, and enforces the limits that protect the person running the node.
//
// The backend decides what to fetch and when; this package only decides
// whether to. It refuses, without touching the network:
//
//   - any host not on its own compiled-in allowlist, so a compromised or
//     mistaken backend cannot use someone's home connection as a general
//     proxy;
//   - any path but that host's point query, and any query string, so even an
//     allowed host can only be asked the one thing this agent exists for;
//   - anything but https;
//   - a second request to the same host inside minHostGap, so a backend bug
//     cannot push a host past its published rate limit from this IP (the
//     node owner's IP is the one that would be banned);
//   - every request while the node is switched off.
//
// It never retries. A failed request is reported back once and that is the
// end of it; resting a rate-limited host is the backend's job.
package poller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AkumasCoffin/nswpsn-node/poll-node/internal/protocol"
)

// AllowedHosts are the only hosts this agent will ever request, each with the
// one path shape it may be asked for: a point query (lat, lon, radius). Each is
// a free ADS-B aggregator's API, and each documents a per-IP limit of about one
// request a second or less.
var AllowedHosts = map[string]*regexp.Regexp{
	"opendata.adsb.fi": regexp.MustCompile(`^/api/v3/lat/` + num + `/lon/` + num + `/dist/` + num + `$`),
	"api.adsb.lol":     regexp.MustCompile(`^/v2/point/` + num + `/` + num + `/` + num + `$`),
}

// num is one decimal number in a path segment.
const num = `-?[0-9]{1,4}(?:\.[0-9]{1,8})?`

const (
	// minHostGap is the shortest gap allowed between two requests to one
	// host. The aggregators document one request a second; a little over
	// that absorbs timer jitter at the backend.
	minHostGap = 950 * time.Millisecond
	// maxBody caps a response as read. A 250 nm point query is roughly 700
	// bytes an aircraft, so even 300 aircraft is about 210 KB.
	maxBody = 480 << 10
	// maxEncoded caps the answer as it will be SENT. It goes back inside one
	// WebSocket frame, and the backend closes any agent socket whose frame
	// passes 1 MB (node-ws.ts MAX_PAYLOAD). JSON escaping can grow a body far
	// more than double (a '<' becomes six bytes), so maxBody alone does not
	// keep the frame under that; this check does, with room for the envelope.
	// A bigger answer fails this one request instead of the whole connection.
	maxEncoded = 1_000_000
	// Timeout bounds, whatever the backend asks for.
	minTimeout     = 1 * time.Second
	maxTimeout     = 15 * time.Second
	defaultTimeout = 8 * time.Second
)

// Poller performs poll requests and keeps the figures the heartbeat reports.
type Poller struct {
	client    *http.Client
	userAgent string
	now       func() time.Time

	enabled atomic.Bool

	mu       sync.Mutex
	lastHost map[string]time.Time
	lastErr  string

	ok, failed, refused atomic.Uint64
}

// New builds a Poller. It starts disabled: requests are refused until the
// backend's config push switches it on.
func New(userAgent string) *Poller {
	return &Poller{
		client: &http.Client{
			// Redirects are not followed: a redirect could lead off the
			// allowlist, and none of the allowed APIs redirect a point query.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		userAgent: userAgent,
		now:       time.Now,
		lastHost:  map[string]time.Time{},
	}
}

// SetEnabled switches polling on or off.
func (p *Poller) SetEnabled(on bool) { p.enabled.Store(on) }

// Enabled reports whether polling is on.
func (p *Poller) Enabled() bool { return p.enabled.Load() }

// Stats returns the counters and last error for the heartbeat.
func (p *Poller) Stats() (ok, failed, refused uint64, lastErr string) {
	p.mu.Lock()
	lastErr = p.lastErr
	p.mu.Unlock()
	return p.ok.Load(), p.failed.Load(), p.refused.Load(), lastErr
}

// Check reports why a request would be refused, or nil if it may be made. It
// does not reserve the host.
func Check(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("bad url: %w", err)
	}
	if u.Scheme != "https" {
		return nil, errors.New("only https is allowed")
	}
	if u.User != nil {
		return nil, errors.New("credentials in the url are not allowed")
	}
	if u.Port() != "" && u.Port() != "443" {
		return nil, errors.New("only the standard https port is allowed")
	}
	host := strings.ToLower(u.Hostname())
	path, ok := AllowedHosts[host]
	if !ok {
		return nil, fmt.Errorf("host %q is not on this agent's allowlist", host)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" || !path.MatchString(u.Path) {
		return nil, fmt.Errorf("only a point query may be asked of %s", host)
	}
	return u, nil
}

// reserve claims the host for a request now, or says how long until it may be
// asked again.
func (p *Poller) reserve(host string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if last, ok := p.lastHost[host]; ok {
		if gap := now.Sub(last); gap < minHostGap {
			return fmt.Errorf("asked again %dms after the last request to %s; the minimum gap is %dms",
				gap.Milliseconds(), host, minHostGap.Milliseconds())
		}
	}
	p.lastHost[host] = now
	return nil
}

func (p *Poller) refuse(msg string) protocol.PollResult {
	p.refused.Add(1)
	return protocol.PollResult{Error: msg, Refused: true}
}

func (p *Poller) fail(res protocol.PollResult) protocol.PollResult {
	p.failed.Add(1)
	p.mu.Lock()
	if res.Error != "" {
		p.lastErr = res.Error
	} else {
		p.lastErr = fmt.Sprintf("HTTP %d", res.Status)
	}
	p.mu.Unlock()
	return res
}

// Fetch makes one request as asked, or refuses it. It never retries.
func (p *Poller) Fetch(ctx context.Context, req protocol.PollRequest) protocol.PollResult {
	if !p.Enabled() {
		return p.refuse("polling is switched off for this node")
	}
	u, err := Check(req.URL)
	if err != nil {
		return p.refuse(err.Error())
	}
	if err := p.reserve(strings.ToLower(u.Hostname())); err != nil {
		return p.refuse(err.Error())
	}

	timeout := defaultTimeout
	if req.TimeoutMs > 0 {
		timeout = time.Duration(req.TimeoutMs) * time.Millisecond
	}
	if timeout < minTimeout {
		timeout = minTimeout
	}
	if timeout > maxTimeout {
		timeout = maxTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := p.now()
	hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return p.refuse("bad request: " + err.Error())
	}
	hreq.Header.Set("Accept", "application/json")
	hreq.Header.Set("User-Agent", p.userAgent)

	resp, err := p.client.Do(hreq)
	if err != nil {
		return p.fail(protocol.PollResult{Error: err.Error(), FetchMs: p.now().Sub(start).Milliseconds()})
	}
	defer resp.Body.Close()

	body, rerr := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	res := protocol.PollResult{
		Status:         resp.StatusCode,
		RetryAfter:     resp.Header.Get("Retry-After"),
		RateLimitReset: resp.Header.Get("X-Ratelimit-Reset"),
		FetchMs:        p.now().Sub(start).Milliseconds(),
	}
	if rerr != nil {
		res.Error = "reading the response: " + rerr.Error()
		return p.fail(res)
	}
	if len(body) > maxBody {
		res.Error = fmt.Sprintf("response over %d bytes; discarded", maxBody)
		return p.fail(res)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// The body of an error page is not useful to the backend and may be
		// large (a Cloudflare challenge), so only the status goes back.
		return p.fail(res)
	}
	res.Body = string(body)
	if enc, err := json.Marshal(res); err != nil || len(enc) > maxEncoded {
		res.Body = ""
		res.Error = fmt.Sprintf("answer over %d bytes once encoded; discarded", maxEncoded)
		return p.fail(res)
	}
	p.ok.Add(1)
	p.mu.Lock()
	p.lastErr = ""
	p.mu.Unlock()
	return res
}
