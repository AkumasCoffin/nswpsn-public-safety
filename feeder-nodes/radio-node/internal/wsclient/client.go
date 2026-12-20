// Package wsclient maintains a persistent outbound WebSocket to the backend:
// it sends a hello on connect, a status heartbeat every 15s, answers cmd
// messages, sends WS pings every 30s (Cloudflare Tunnel kills idle WS ~100s),
// and reconnects with backoff.
package wsclient

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/agentcfg"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/chanmgr"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/configapply"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/protocol"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/rdioctl"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/sdrctl"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/sitesurvey"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/supervise"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/update"
	"github.com/AkumasCoffin/nswpsn-node/radio-node/internal/version"
)

const (
	statusInterval         = 15 * time.Second
	spectrumStatusInterval = 3 * time.Second // faster status cadence while a spectrum stream is live
	// liveStatusInterval: cadence while staff are watching the fleet Live view.
	// A P25 over is often shorter than 15s, so at the heartbeat rate calls were
	// starting and ending between two reports and never appeared at all — the
	// view looked delayed and half-empty no matter how fast the server pushed,
	// because the data underneath it was never fresher than 15s.
	liveStatusInterval = 1 * time.Second
	pingInterval       = 30 * time.Second
	readDeadline       = 90 * time.Second
	writeWait          = 10 * time.Second
	backoffInitial     = 1 * time.Second
	backoffMax         = 30 * time.Second // transient drops recover fast
	backoffDisabled    = 30 * time.Second // 401/403 (disabled / role removed): retry every ~30s so re-enabling recovers quickly
	backoffStableReset = 15 * time.Second // a session must stay up this long before it resets the network backoff

	updateInitialDelay = 30 * time.Second // let the WS settle before the first update check
	updateInterval     = 6 * time.Hour    // periodic update check cadence

	// surveyMaxDuration is the agent-side ceiling on one RF site survey. The
	// backend expires a survey it has not heard about in 45 minutes, so the
	// agent must give up (and restore the node's real configuration) before
	// that — a node left running survey channels is a node off the air.
	surveyMaxDuration = 40 * time.Minute
)

// depthProvider is the subset of the queue the client needs.
type depthProvider interface {
	Depth() int
}

// dropProvider reports calls accepted from rdio but never persisted. Optional
// so the client keeps working if nothing supplies it (tests, pager builds).
type dropProvider interface {
	Dropped() uint64
}

// expiryProvider reports calls discarded for exceeding the queue's age bound.
// Satisfied by *queue.Queue; optional so a build without one still compiles.
type expiryProvider interface {
	Expired() uint64
}

// Client owns the WS connection lifecycle.
type Client struct {
	cfg *agentcfg.Config
	sup *supervise.Supervisor
	q   depthProvider

	sdr  *sdrctl.Client       // REST client for the SDR-Trunk control server
	spec *sdrctl.SpectrumConn // shared spectrum WS (ref-counted per tuner)

	rdio         *rdioctl.Client // local rdio-scanner admin client (config apply)
	rdioPassword string          // resolved local rdio admin password

	applyMu     sync.Mutex // serializes config applies so two pushes can't race
	lastApplyAt time.Time  // when the last apply finished (guarded by applyMu) — burst dedup only

	// At most ONE apply running and ONE waiting, latest wins.
	//
	// Every configPush used to spawn a goroutine that then blocked on applyMu,
	// so a backend fan-out burst queued N goroutines each pinning a full
	// ConfigPayload plus its raw JSON — and the burst-dedup window below could
	// not bound the pile-up, because it is only evaluated after the lock is
	// won. An apply restarts sdrtrunk and bounces rdio, so that lock can be
	// held for tens of seconds.
	//
	// Superseding the waiting push rather than queueing it is also just
	// correct: applying a config that a newer one has already replaced only
	// churns the node.
	pushMu      sync.Mutex
	pushRunning bool
	pushPending []byte
	updateMu    sync.Mutex // serializes update checks (manifest + component ensure + self-update)

	swapScheduled atomic.Bool // one-shot guard: at most one self-update swap+restart in flight

	// liveWatch: ≥1 staff browser has the fleet Live view open. Set by the
	// server (TypeLiveWatch), never inferred here — the agent cannot know who
	// is looking. Cleared in session() before the read/status loops start, so a
	// dropped session can't strand the node at the fast cadence forever.
	liveWatch atomic.Bool
	// statusNow asks the status loop for an immediate send. Buffered depth 1 and
	// non-blocking on the send side: the read loop must never block on this.
	statusNow chan struct{}

	// drops reports calls lost between rdio and the queue (may be nil).
	drops dropProvider

	// Component versions the RUNNING processes were launched with (snapshot of the
	// current.txt pointers at startup, i.e. what resolveSDRTrunk/resolveRdio
	// actually exec'd). A component self-update only downloads + flips the pointer;
	// the live JVM keeps running the old build until the agent process restarts and
	// re-resolves the version-pinned path. We compare against these to know when a
	// download requires a restart to actually take effect.
	runningComp map[string]string

	verMu          sync.Mutex // guards appliedVersion
	appliedVersion string     // config version last successfully applied (persisted)

	// Automatic channel management: the manager's policy (derived from the
	// latest parsed configPush, seeded from the persisted applied config at
	// startup) and its status-frame snapshot provider.
	chanPolMu sync.Mutex
	chanPol   chanmgr.Policy
	chanSnap  func() any
	gpsSnap   func() any

	// RF site survey: at most one at a time, cancellable by staff. The
	// running flag is also what pauses the channel manager — a survey owns
	// the node's channel set while it runs.
	surveyRunning atomic.Bool
	surveyMu      sync.Mutex
	surveyCancel  context.CancelFunc
	surveySnap    func() any
	surveyRunner  surveyRunner

	// localListen is the LAN listener page (internal/localweb), if running.
	localListen localListener

	writeMu sync.Mutex // serializes all conn writes (gorilla forbids concurrent writers)
	conn    *websocket.Conn
}

// New builds a WS client. q must expose Depth(). controlPort/controlToken are
// the SDR-Trunk control server's REST port and per-boot bearer token (the
// spectrum WS is controlPort+1); both the REST client and the spectrum WS are
// built here so they share the same port/token as the launched sdrtrunk.
func New(cfg *agentcfg.Config, sup *supervise.Supervisor, q depthProvider, controlPort int, controlToken string, rdio *rdioctl.Client, rdioPassword string) *Client {
	c := &Client{
		cfg: cfg, sup: sup, q: q, rdio: rdio, rdioPassword: rdioPassword,
		// Allocated once for the client's lifetime, not per session: the status
		// loop of a session that is still winding down would otherwise read a
		// field the next session had already replaced.
		statusNow: make(chan struct{}, 1),
	}
	c.sdr = sdrctl.New(controlPort, controlToken)
	// Snapshot the versions the running processes were launched with. New() runs
	// after resolveSDRTrunk/resolveRdio have already exec'd the components, so the
	// current.txt pointers reflect exactly what is live right now.
	c.runningComp = map[string]string{
		"sdrtrunk": update.InstalledVersion("sdrtrunk", cfg.DataDir),
		"rdio":     update.InstalledVersion("rdio", cfg.DataDir),
	}
	c.loadAppliedVersion()
	// Seed the channel-management policy from the persisted applied config, so
	// the manager honours a per-node disable / per-channel opt-outs from the
	// very first tick after a restart — not only after the next configPush.
	if raw, err := os.ReadFile(cfg.AppliedConfigPath()); err == nil {
		var payload configapply.ConfigPayload
		if jerr := json.Unmarshal(raw, &payload); jerr == nil {
			c.setChanPolicy(payload)
		}
	}
	// Each spectrum binary frame is relayed verbatim up the node WS.
	c.spec = sdrctl.NewSpectrumConn(controlPort, controlToken, func(b []byte) {
		if err := c.SendBinary(b); err != nil {
			log.Printf("wsclient: spectrum frame relay failed: %v", err)
		}
	})
	return c
}

// SetDropProvider supplies the relay's dropped-call counter for the status
// frame. Separate from New because the relay listener and the WS client are
// constructed independently in main.
func (c *Client) SetDropProvider(d dropProvider) { c.drops = d }

// SetChanMgrSnapshot supplies the channel manager's status-frame snapshot.
func (c *Client) SetChanMgrSnapshot(fn func() any) { c.chanSnap = fn }

// SetGPSSnapshot supplies the position watcher's status-frame snapshot.
func (c *Client) SetGPSSnapshot(fn func() any) { c.gpsSnap = fn }

// surveyRunner is the slice of the site-survey runner the client drives.
type surveyRunner interface {
	Run(ctx context.Context, req sitesurvey.Request)
}

// SetSurveyRunner supplies the site-survey runner (radio nodes only).
func (c *Client) SetSurveyRunner(r surveyRunner) { c.surveyRunner = r }

// SetSurveySnapshot supplies the site survey's status-frame snapshot.
func (c *Client) SetSurveySnapshot(fn func() any) { c.surveySnap = fn }

// localListener is the slice of internal/localweb the status frame reads.
type localListener interface {
	Port() int
	Host() string
}

// SetLocalListener supplies the LAN listener page for the status frame.
func (c *Client) SetLocalListener(l localListener) { c.localListen = l }

// localListenReport says where the owner can open the listener page, or nil
// while it is not bound. A page bound to every interface is reported on the
// machine's outbound LAN address; one bound to a loopback address is not
// reachable from the network and is not reported at all.
func (c *Client) localListenReport() *protocol.LocalListen {
	if c.localListen == nil {
		return nil
	}
	port := c.localListen.Port()
	if port == 0 {
		return nil
	}
	bound := c.localListen.Host()
	if bound == "localhost" {
		return nil
	}
	ip := localIP()
	if parsed := net.ParseIP(bound); parsed != nil {
		if parsed.IsLoopback() {
			return nil
		}
		if !parsed.IsUnspecified() {
			ip = bound // bound to one specific interface: that is the address
		}
	}
	if ip == "" {
		return nil
	}
	host, _ := os.Hostname()
	return &protocol.LocalListen{Port: port, IP: ip, Host: host}
}

// SurveyRunning reports whether a site survey currently owns the node's
// channel set. The channel manager uses it as its pause signal.
func (c *Client) SurveyRunning() bool { return c.surveyRunning.Load() }

// SurveyImport is the survey's config lever: re-import the node's real
// configuration with `extra` test channels appended, optionally with the
// node's own channels silenced so the survey has the tuners to itself (nil +
// false = restore the node exactly as it was). It takes applyMu, so a config
// push cannot interleave with an import, and stamps lastApplyAt so the channel
// manager stays quiesced for its usual window afterwards rather than judging a
// world that just changed.
func (c *Client) SurveyImport(extra []configapply.ChannelPlan, silenceOwn bool) error {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()

	var payload configapply.ConfigPayload
	raw, err := os.ReadFile(c.cfg.AppliedConfigPath())
	switch {
	case err == nil:
		if jerr := json.Unmarshal(raw, &payload); jerr != nil {
			return fmt.Errorf("last-applied config unreadable: %w", jerr)
		}
	case os.IsNotExist(err):
		// A node that has never had a config applied — exactly the first-install
		// case the automatic survey exists for. Its real configuration is empty,
		// so an empty payload IS the truth to restore to.
		log.Printf("wsclient: survey import with no applied config on disk; treating the node's real config as empty")
	default:
		return err
	}

	ierr := configapply.ImportVceOnly(payload, extra, silenceOwn, configapply.Deps{
		DataDir:         c.cfg.DataDir,
		PresetsDir:      c.cfg.PresetsDir,
		SDRTrunkAppRoot: c.cfg.SDRTrunkAppRoot,
		SDR:             c.sdr,
	})
	c.lastApplyAt = time.Now()
	return ierr
}

// BootImport re-imports the last-applied config into a freshly-launched
// sdrtrunk-vce, under the SAME lock a pushed apply takes. It reports whether
// the import actually ran.
//
// The lock is the whole point. The backend pushes config straight after hello
// whenever the node's applied version differs from its own — exactly the boots
// where this import matters — so there were two writers to /config/import and
// the last one to land won. When that was the boot import, sdrtrunk ran the OLD
// channel set while the agent had already persisted the new payload, recorded
// its version and acked configApplied: the backend saw a node in sync and never
// pushed again, so a channel the operator had just disabled kept decoding and a
// new one stayed missing until the next edit or restart.
//
// An apply that has already completed is by definition newer than anything on
// disk, so the import is SKIPPED rather than ordered behind it. The payload is
// read here, with the lock held, for the same reason: a push that landed during
// the wait for the control server has already persisted its own.
func (c *Client) BootImport() (bool, error) {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()

	if !c.lastApplyAt.IsZero() {
		return false, nil
	}
	raw, err := os.ReadFile(c.cfg.AppliedConfigPath())
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil // nothing applied yet — vce runs its own database
		}
		return false, err
	}
	var payload configapply.ConfigPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return false, fmt.Errorf("last-applied config unreadable: %w", err)
	}
	if ierr := configapply.ImportOnBoot(payload, configapply.Deps{
		DataDir:         c.cfg.DataDir,
		PresetsDir:      c.cfg.PresetsDir,
		SDRTrunkAppRoot: c.cfg.SDRTrunkAppRoot,
		SDR:             c.sdr,
	}); ierr != nil {
		// Deliberately NOT stamped on failure: nothing was restarted, so the
		// channel manager has nothing to quiesce for, and a backend re-push of
		// this same version must not be dropped by the burst-dedup window.
		return true, ierr
	}
	c.lastApplyAt = time.Now()
	return true, nil
}

// setChanPolicy derives the channel manager's policy from a parsed configPush.
func (c *Client) setChanPolicy(p configapply.ConfigPayload) {
	pol := chanmgr.Policy{}
	if p.ChannelManagement != nil && p.ChannelManagement.Enabled != nil && !*p.ChannelManagement.Enabled {
		pol.Disabled = true
	}
	for _, ch := range p.Channels {
		if ch.AutoManage != nil && !*ch.AutoManage {
			if pol.OptedOut == nil {
				pol.OptedOut = map[string]bool{}
			}
			pol.OptedOut[strings.TrimSpace(ch.Name)] = true
		}
	}
	c.chanPolMu.Lock()
	c.chanPol = pol
	c.chanPolMu.Unlock()
}

// ChanPolicy returns the channel manager's current policy.
func (c *Client) ChanPolicy() chanmgr.Policy {
	c.chanPolMu.Lock()
	defer c.chanPolMu.Unlock()
	return c.chanPol
}

// LastApplyAt reports when the last config apply finished. It takes applyMu,
// so it BLOCKS while an apply is in flight — which pauses the channel manager
// for exactly the window it must not act in anyway.
func (c *Client) LastApplyAt() time.Time {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	return c.lastApplyAt
}

// SendBinary writes a binary frame up the node WS under the shared write mutex.
func (c *Client) SendBinary(b []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	conn := c.conn
	if conn == nil {
		return errors.New("wsclient: no active connection")
	}
	_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
	return conn.WriteMessage(websocket.BinaryMessage, b)
}

// Run connects and services the WS until ctx is cancelled, reconnecting with
// backoff. It never returns except on ctx cancel.
func (c *Client) Run(ctx context.Context) {
	// Periodic self/component update checks run independently of the WS session
	// so they survive reconnects. Best-effort and placeholder-safe.
	go c.updateLoop(ctx)

	backoff := backoffInitial
	for {
		if ctx.Err() != nil {
			return
		}

		sessStart := time.Now()
		connected, rejected, err := c.session(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Printf("wsclient: session ended: %v", err)
		}

		// A healthy session that STAYED UP resets the network backoff so a
		// long-lived connection doesn't inherit a huge delay from earlier flaps.
		// Require a minimum stable duration: a server that accepts the handshake
		// then immediately drops must NOT keep resetting backoff to 1s (that would
		// be a ~1s reconnect storm), so only a genuinely stable session resets it.
		if connected && time.Since(sessStart) >= backoffStableReset {
			backoff = backoffInitial
		}

		// Choose backoff cadence: slower if the server rejected the handshake
		// (e.g. node disabled -> 403), faster for transient network drops.
		var wait time.Duration
		if rejected {
			wait = jitter(backoffDisabled)
		} else {
			wait = jitter(backoff)
			backoff *= 2
			if backoff > backoffMax {
				backoff = backoffMax
			}
		}
		log.Printf("wsclient: reconnecting in %s", wait.Round(time.Millisecond))
		if !sleepCtx(ctx, wait) {
			return
		}
	}
}

// session performs one full connect->serve cycle. It returns connected=true if
// the WS handshake succeeded (so the caller can reset backoff), and rejected=true
// if the handshake was rejected by the server (so the caller backs off at a
// slower cadence).
func (c *Client) session(ctx context.Context) (connected bool, rejected bool, err error) {
	url := c.cfg.WSURL + "/api/node-ws/agent"
	hdr := http.Header{
		"X-Node-Token":   {c.cfg.NodeToken},
		"X-Node-Install": {c.cfg.InstallID},
		"User-Agent":     {version.UserAgent()},
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
	}
	conn, resp, dialErr := dialer.DialContext(ctx, url, hdr)
	if dialErr != nil {
		if resp != nil {
			// Only a genuine auth rejection (401 bad token / 403 disabled or
			// role removed) is a persistent condition worth the slow backoff.
			// 5xx/502 etc. are transient (a backend restart / deploy behind
			// Cloudflare) — treat those like a network drop so the node
			// reconnects promptly instead of sitting out the slow cadence.
			rejected := resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden
			log.Printf("wsclient: dial %s failed: status=%d (rejected=%t)", url, resp.StatusCode, rejected)
			return false, rejected, dialErr
		}
		return false, false, dialErr
	}
	log.Printf("wsclient: connected to %s", url)

	c.writeMu.Lock()
	// Cap what one server frame may make us allocate. Without it a single
	// oversized frame (a broken or compromised backend, or a bad proxy) is
	// read whole into memory. A radio config push carries every talkgroup of every agency, so this is generous; it bounds a bad frame, it does not size a normal one.
	conn.SetReadLimit(16 << 20)
	c.conn = conn
	c.writeMu.Unlock()

	defer func() {
		c.writeMu.Lock()
		c.conn = nil
		c.writeMu.Unlock()
		_ = conn.Close()
		// Tear down any spectrum stream with the session. Without this, sdrtrunk
		// keeps pushing frames to a socket that is gone: every frame fails
		// SendBinary and logs, ~10/s forever, and each reconnect leaks another
		// spectrum socket and read goroutine. Staff must re-request the stream
		// after a reconnect anyway, so nothing useful is lost.
		c.spec.Close()
	}()

	// Read deadline + pong handler: a dead peer trips the read loop.
	_ = conn.SetReadDeadline(time.Now().Add(readDeadline))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(readDeadline))
	})

	// Reset the live-watch cadence HERE, before any frame can be read and before
	// the status loop starts. Doing it inside statusLoop was a race: the server
	// replays liveWatch on connect, that frame can already be buffered, and
	// handleLiveWatch would set true only for the goroutine to clobber it back
	// to false. Since the server only sends on 0<->1 transitions it would never
	// re-send, leaving the node at the slow cadence for the whole session.
	c.liveWatch.Store(false)
	// Drain any nudge left by the previous session rather than reallocating the
	// channel: the old session's statusLoop may still be winding down, and
	// swapping the field under it would be a data race.
	select {
	case <-c.statusNow:
	default:
	}

	// Send hello.
	if err := c.sendHello(conn); err != nil {
		return true, false, err
	}

	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go c.statusLoop(sessCtx, conn)
	go c.pingLoop(sessCtx, conn)

	// Read loop (blocks until error/close/ctx).
	return true, false, c.readLoop(sessCtx, conn)
}

func (c *Client) sendHello(conn *websocket.Conn) error {
	hostname, _ := os.Hostname()
	h := protocol.Hello{
		ProtocolVersion: protocol.ProtocolVersion,
		AgentVersion:    version.Version,
		// Report the versions actually RUNNING (snapshot of what was launched), not
		// the on-disk current.txt pointer — a component download flips the pointer
		// before the process restarts, so the pointer would falsely advertise the
		// new version while the old build is still live. runningComp reflects reality.
		SDRTrunkVersion:      c.runningComp["sdrtrunk"],
		RdioVersion:          c.runningComp["rdio"],
		OS:                   runtime.GOOS,
		Arch:                 runtime.GOARCH,
		Hostname:             hostname,
		AppliedConfigVersion: c.getAppliedVersion(),
		Kind:                 c.cfg.Kind,
		LocalIP:              localIP(),
	}
	return c.writeType(conn, protocol.TypeHello, h, "")
}

// handleLiveWatch switches the status cadence while staff watch the fleet Live
// view. Sending one status immediately on the way UP matters: otherwise the
// viewer stares at whatever the last heartbeat left behind for up to 15s, which
// is the exact complaint the fast cadence exists to fix.
func (c *Client) handleLiveWatch(env *protocol.Envelope) {
	var d struct {
		On bool `json:"on"`
	}
	if len(env.Data) > 0 {
		if err := json.Unmarshal(env.Data, &d); err != nil {
			log.Printf("wsclient: bad liveWatch payload: %v", err)
			return
		}
	}
	if c.liveWatch.Swap(d.On) == d.On {
		return // no change
	}
	log.Printf("wsclient: live watch %t (status cadence %v)", d.On,
		map[bool]time.Duration{true: liveStatusInterval, false: statusInterval}[d.On])
	if d.On {
		// NUDGE the status loop rather than sending from here. This runs on the
		// read-loop goroutine, and sendStatus makes four REST calls to the JVM at
		// a 4s timeout each — sending inline stalled the read loop for up to ~16s
		// with sdrtrunk wedged, during which no cmd/configPush is processed AND
		// gorilla's ping handler (which only runs inside ReadMessage) cannot
		// answer the server's pings, so the backend drops the node.
		select {
		case c.statusNow <- struct{}{}:
		default: // already pending — one refresh is enough
		}
	}
}

// statusLoop sends the heartbeat until ctx is cancelled or a write fails.
//
// A write failure tears the SESSION down rather than just returning. Returning
// quietly left the read loop running, so session() never returned and Run()
// never reconnected: the node held a live socket while sending no heartbeat at
// all, and the fleet page had no way to tell. One transient writeWait overrun
// was enough, and the 1s live cadence makes 15x more writes contend for the
// write mutex with spectrum frames.
func (c *Client) statusLoop(ctx context.Context, conn *websocket.Conn) {
	defer func() {
		// Unblock readLoop so session() returns and Run() reconnects.
		if ctx.Err() == nil {
			_ = conn.Close()
		}
	}()
	// Tick at the FASTEST cadence any mode needs and decide per-tick whether
	// enough time has elapsed for the currently-desired interval:
	// statusInterval normally, spectrumStatusInterval while ≥1 spectrum stream
	// is live, liveStatusInterval while staff are watching the fleet Live view.
	// A slower ticker would cap every mode at its own period.
	t := time.NewTicker(liveStatusInterval)
	defer t.Stop()
	// Stamp `last` BEFORE the send: the ticker is already running, so timing
	// from after a slow first send would push the first live interval out to 2s.
	last := time.Now()
	// Send one immediately so the server has fresh state.
	if err := c.sendStatus(conn); err != nil {
		log.Printf("wsclient: status send failed, ending session: %v", err)
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.statusNow:
			// Someone started watching Live; refresh now rather than making them
			// stare at the last heartbeat for up to statusInterval.
			if err := c.sendStatus(conn); err != nil {
				log.Printf("wsclient: status send failed, ending session: %v", err)
				return
			}
			last = time.Now()
		case now := <-t.C:
			interval := statusInterval
			if c.spec.ActiveCount() > 0 {
				interval = spectrumStatusInterval
			}
			// Live watching wins: it is the tightest of the three.
			if c.liveWatch.Load() {
				interval = liveStatusInterval
			}
			// Small slack so ticker jitter doesn't push a send one tick late.
			if now.Sub(last) < interval-50*time.Millisecond {
				continue
			}
			if err := c.sendStatus(conn); err != nil {
				log.Printf("wsclient: status send failed, ending session: %v", err)
				return
			}
			last = now
		}
	}
}

// sendStatus builds and sends the heartbeat, enriching tuners/channels/events
// from the SDR-Trunk control server. If the control server is unreachable
// (sdrtrunk down or still starting) those lists stay empty and, when the
// supervisor believes the process is running, components["sdrtrunk"] is
// downgraded to "unreachable" so staff can tell a live process from a
// responsive control API.
func (c *Client) sendStatus(conn *websocket.Conn) error {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	comps := c.sup.Status()
	tuners := []any{}
	channels := []any{}
	activeCalls := []any{}
	events := []any{}
	var calibrated, jmbeInstalled *bool

	// Node readiness (calibration + JMBE) from the control server /status.
	if ss, err := c.sdr.Status(); err == nil {
		calibrated = ss.Calibrated
		jmbeInstalled = ss.JmbeInstalled
	}

	// Each fetch stands on its own. These used to be nested inside a successful
	// /tuners call, so ONE slow tuner enumeration - a 4s timeout, a device
	// hiccup - reported zero channels, zero calls and zero events even though
	// /channels would have answered fine. Downstream that is indistinguishable
	// from "nothing is on air", so the Live view silently emptied.
	if ts, err := c.sdr.Tuners(); err == nil {
		for _, tuner := range ts {
			tuners = append(tuners, tuner)
		}
	}

	cs, acs, chErr := c.sdr.Channels()
	if chErr == nil {
		for _, ch := range cs {
			channels = append(channels, ch)
		}
		for _, ac := range acs {
			activeCalls = append(activeCalls, ac)
		}
	} else if comps["sdrtrunk"] == supervise.StatusRunning {
		// /channels is the call picture, so failing it IS the control API being
		// unreachable - and the backend keys on this exact value to tell an
		// empty frame that means "degraded" from one that means "quiet", and so
		// hold the calls it already knows about rather than ending them all.
		comps["sdrtrunk"] = "unreachable"
	}

	if evs, err := c.sdr.Events(20); err == nil {
		for _, e := range evs {
			events = append(events, e)
		}
	}

	st := protocol.Status{
		Tuners:      tuners,
		Channels:    channels,
		ActiveCalls: activeCalls,
		Events:      events,
		Components:  comps,
		QueueDepth:  c.q.Depth(),
		UploadsDropped: func() uint64 {
			if c.drops == nil {
				return 0
			}
			return c.drops.Dropped()
		}(),
		UploadsExpired: func() uint64 {
			if e, ok := c.q.(expiryProvider); ok {
				return e.Expired()
			}
			return 0
		}(),
		CPUPct:        0, // best-effort; not computed in Phase 2
		MemMB:         int(ms.Alloc / (1024 * 1024)),
		DiskFreeMB:    0, // best-effort; not computed in Phase 2
		ConfigVersion: c.appliedVersionPtr(),
		Calibrated:    calibrated,
		JmbeInstalled: jmbeInstalled,
	}
	if c.chanSnap != nil {
		st.ChannelManager = c.chanSnap()
	}
	if c.gpsSnap != nil {
		st.GPS = c.gpsSnap()
	}
	if c.surveySnap != nil {
		st.SiteSurvey = c.surveySnap()
	}
	st.LocalListen = c.localListenReport()
	return c.writeType(conn, protocol.TypeStatus, st, "")
}

func (c *Client) pingLoop(ctx context.Context, conn *websocket.Conn) {
	t := time.NewTicker(pingInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.writeMu.Lock()
			err := conn.WriteControl(websocket.PingMessage, []byte("ping"), time.Now().Add(writeWait))
			c.writeMu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func (c *Client) readLoop(ctx context.Context, conn *websocket.Conn) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		env, perr := protocol.ParseEnvelope(msg)
		if perr != nil {
			log.Printf("wsclient: bad frame: %v", perr)
			continue
		}
		c.handle(conn, env)
	}
}

func (c *Client) handle(conn *websocket.Conn, env *protocol.Envelope) {
	switch env.T {
	case protocol.TypeHelloAck:
		var ack protocol.HelloAck
		_ = json.Unmarshal(env.Data, &ack)
		log.Printf("wsclient: helloAck ok=%t serverProto=%d updateAvailable=%t", ack.OK, ack.ServerProtocolVersion, ack.UpdateAvailable)

	case protocol.TypeCmd:
		c.handleCmd(conn, env)

	case protocol.TypeSpectrumStart:
		c.handleSpectrumStart(env)

	case protocol.TypeSpectrumStop:
		c.handleSpectrumStop(env)

	case protocol.TypeLiveWatch:
		c.handleLiveWatch(env)

	case protocol.TypeConfigPush:
		c.handleConfigPush(env)

	case protocol.TypeDisabled:
		log.Printf("wsclient: server reports node disabled; will let socket close and back off")

	case protocol.TypeNodeDelete:
		c.handleNodeDelete()

	default:
		log.Printf("wsclient: ignoring unknown message type %q", env.T)
	}
}

// handleNodeDelete is the agent side of the coordinated-delete protocol:
// backend sends nodeDelete, agent wipes its credentials from agent.yaml, acks,
// and exits with status 66. The installer-generated systemd unit has
// RestartPreventExitStatus=66, so the unit stays dead until the operator
// re-runs the installer. On an older unit without that directive, systemd
// will restart the process — which boots into an un-enroled state and
// exits fast again, still better than silent 401 backoff forever.
//
// Wipe BEFORE ack so a crash between ack-sent and wipe-done can't leave the
// agent holding usable credentials for a row the backend thinks is gone.
func (c *Client) handleNodeDelete() {
	log.Printf("wsclient: received nodeDelete from backend; wiping local credentials and exiting")
	if err := c.cfg.WipeCredentials(); err != nil {
		log.Printf("wsclient: WipeCredentials failed: %v (ack + exit anyway so backend finalises)", err)
	} else {
		log.Printf("wsclient: wiped node_token + install_id from %s", c.cfg.Path)
	}
	if err := c.sendMessage(protocol.TypeNodeDeleteAck, nil); err != nil {
		log.Printf("wsclient: send nodeDeleteAck failed: %v (backend sweeper will finalise)", err)
	}
	time.Sleep(500 * time.Millisecond) // let the ack flush
	log.Printf("wsclient: exiting with status 66 (RestartPreventExitStatus) — re-run installer to re-enrol")
	os.Exit(66)
}

// handleSpectrumStart opens/reuses the SDR-Trunk spectrum WS and starts the
// requested tuner's stream; binary frames are relayed via the onBinary
// callback wired in New. No cmdResult is expected for spectrum control.
func (c *Client) handleSpectrumStart(env *protocol.Envelope) {
	var d struct {
		TunerID string `json:"tunerId"`
		FPS     int    `json:"fps"`
		Bins    int    `json:"bins"`
	}
	if err := json.Unmarshal(env.Data, &d); err != nil || d.TunerID == "" {
		log.Printf("wsclient: spectrumStart: bad data")
		return
	}
	if err := c.spec.Start(d.TunerID, d.FPS, d.Bins); err != nil {
		log.Printf("wsclient: spectrumStart(%s) failed: %v", d.TunerID, err)
	}
}

// handleSpectrumStop stops the requested tuner's spectrum stream; the shared WS
// closes automatically when no streams remain.
func (c *Client) handleSpectrumStop(env *protocol.Envelope) {
	var d struct {
		TunerID string `json:"tunerId"`
	}
	if err := json.Unmarshal(env.Data, &d); err != nil || d.TunerID == "" {
		log.Printf("wsclient: spectrumStop: bad data")
		return
	}
	if err := c.spec.Stop(d.TunerID); err != nil {
		log.Printf("wsclient: spectrumStop(%s) failed: %v", d.TunerID, err)
	}
}

// configReapplyDedupWindow is how recently the SAME config version must have been
// applied for a re-push to be skipped. Long enough to absorb a backend fan-out burst,
// short enough that a deliberate re-apply (boot, manual Save & sync, a later edit that
// happens to hash the same) still runs.
const configReapplyDedupWindow = 15 * time.Second

// handleConfigPush applies a pushed ConfigPayload. The apply runs on a
// background goroutine so it never blocks the WS read loop, and applies are
// At most one apply runs at a time and at most one push waits behind it,
// newest winning — see pushPending. On success the apply records + persists
// the applied config version and sends configApplied; on failure it sends
// configError with the failing stage.
func (c *Client) handleConfigPush(env *protocol.Envelope) {
	var payload configapply.ConfigPayload
	if err := json.Unmarshal(env.Data, &payload); err != nil {
		_ = c.sendMessage(protocol.TypeConfigError, protocol.ConfigError{
			Stage:   "parse",
			Message: "malformed configPush: " + err.Error(),
		})
		return
	}

	c.pushMu.Lock()
	if c.pushRunning {
		// An apply is in flight. Replace anything already waiting: the newest
		// config is the only one worth applying next.
		if c.pushPending != nil {
			log.Printf("wsclient: superseding a queued config push")
		}
		c.pushPending = env.Data
		c.pushMu.Unlock()
		return
	}
	c.pushRunning = true
	c.pushMu.Unlock()

	go func() {
		defer func() {
			// Drain whatever arrived while this one ran, then clear the flag.
			for {
				c.pushMu.Lock()
				next := c.pushPending
				c.pushPending = nil
				if next == nil {
					c.pushRunning = false
					c.pushMu.Unlock()
					return
				}
				c.pushMu.Unlock()
				c.applyConfigPayload(next)
			}
		}()
		c.applyConfigPayload(env.Data)
	}()
}

// applyConfigPayload runs one config apply to completion. Called only from the
// single apply goroutine above, so applyMu now guards lastApplyAt rather than
// concurrent applies — kept because nothing else should be able to interleave.
func (c *Client) applyConfigPayload(data []byte) {
	var payload configapply.ConfigPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		_ = c.sendMessage(protocol.TypeConfigError, protocol.ConfigError{
			Stage:   "parse",
			Message: "malformed configPush: " + err.Error(),
		})
		return
	}

	// The channel-management policy reflects operator intent the moment the
	// push parses — even if the apply then fails, the manager should follow
	// the operator's latest word (it reconciles against live state anyway).
	c.setChanPolicy(payload)

	{
		c.applyMu.Lock()
		defer c.applyMu.Unlock()

		// Drop a rapid RE-PUSH of the version we just applied. The backend can fan the
		// same config out several times in a burst (e.g. after unrelated node edits),
		// and re-applying each time churns sdrtrunk + bounces rdio. Only dedup within a
		// short window so a DELIBERATE re-apply still runs — on boot (to (re)apply tuner
		// ppm/gain + restart channels), on a manual Save & sync, or any change after a
		// pause. A failed apply never records the version, so retries always go through.
		if payload.ConfigVersion != "" && payload.ConfigVersion == c.getAppliedVersion() &&
			!c.lastApplyAt.IsZero() && time.Since(c.lastApplyAt) < configReapplyDedupWindow {
			log.Printf("wsclient: config version %s re-pushed within %s; skipping", payload.ConfigVersion, configReapplyDedupWindow)
			_ = c.sendMessage(protocol.TypeConfigApplied, protocol.ConfigApplied{ConfigVersion: payload.ConfigVersion})
			return
		}

		log.Printf("wsclient: applying config version %s", payload.ConfigVersion)
		deps := configapply.Deps{
			DataDir:         c.cfg.DataDir,
			PresetsDir:      c.cfg.PresetsDir,
			SDRTrunkAppRoot: c.cfg.SDRTrunkAppRoot,
			Rdio:            c.rdio,
			SDR:             c.sdr,
			Supervisor:      c.sup,
			RdioPassword:    c.rdioPassword,
		}

		applyErr := configapply.Apply(payload, deps)

		// Persist the payload for the startup pre-launch playlist render whenever the
		// PLAYLIST stage succeeded — even if rdio failed — so SDR-Trunk always boots
		// from the current config regardless of a flaky local rdio.
		if !configapply.HasStage(applyErr, "playlist") && !configapply.HasStage(applyErr, "reload") {
			if perr := c.persistAppliedPayload(data); perr != nil {
				log.Printf("wsclient: persist applied config payload failed: %v", perr)
			}
		}

		if applyErr != nil {
			stage, msg := "apply", applyErr.Error()
			var se *configapply.StageError
			if errors.As(applyErr, &se) {
				stage = se.Stage
				msg = se.Message
				if se.Err != nil {
					msg = se.Message + ": " + se.Err.Error()
				}
			}
			log.Printf("wsclient: config apply failed at stage %q: %s", stage, msg)
			_ = c.sendMessage(protocol.TypeConfigError, protocol.ConfigError{Stage: stage, Message: msg})
			return
		}

		c.setAppliedVersion(payload.ConfigVersion)
		c.lastApplyAt = time.Now() // held under applyMu; gates the burst-dedup window
		if err := c.persistAppliedVersion(payload.ConfigVersion); err != nil {
			log.Printf("wsclient: persist applied config version failed: %v", err)
		}
		log.Printf("wsclient: config version %s applied", payload.ConfigVersion)
		_ = c.sendMessage(protocol.TypeConfigApplied, protocol.ConfigApplied{ConfigVersion: payload.ConfigVersion})
	}
}

func (c *Client) handleCmd(conn *websocket.Conn, env *protocol.Envelope) {
	var cmd protocol.Command
	if err := json.Unmarshal(env.Data, &cmd); err != nil {
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "malformed cmd"})
		return
	}

	switch cmd.Action {
	case "restartComponent":
		var a struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(cmd.Args, &a)
		if a.Name == "" {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "missing component name"})
			return
		}
		// Logged BEFORE the kill so the journal shows why the component died.
		// Without this the only trace is "supervise: <name> exited: signal:
		// killed", which is indistinguishable from a crash — diagnosing an
		// interrupted first-run calibration meant cross-referencing the
		// server's staff-command audit to find out the restart was commanded.
		log.Printf("wsclient: restartComponent %q requested by staff", a.Name)
		if err := c.sup.Restart(a.Name); err != nil {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
			return
		}
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: true, Message: "restarting " + a.Name})

	case "rebootAgent":
		log.Printf("wsclient: rebootAgent requested")
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: true, Message: "rebooting agent"})
		// Give the reply a moment to flush, then exit — via update.RestartAgent,
		// which is what actually brings the service back on each platform.
		go func() {
			time.Sleep(500 * time.Millisecond)
			update.RestartAgent("rebootAgent requested by staff", 0)
		}()

	case "tunerSet":
		var a struct {
			TunerID    string          `json:"tunerId"`
			Frequency  *int64          `json:"frequency"`
			PPM        *float64        `json:"ppm"`
			Gain       *int            `json:"gain"`
			GainParams json.RawMessage `json:"gainParams"`
			SampleRate *float64        `json:"sampleRate"`
			AutoPpm    *bool           `json:"autoPpm"`
		}
		_ = json.Unmarshal(cmd.Args, &a)
		if a.TunerID == "" {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "missing tunerId"})
			return
		}
		var done []string
		if a.SampleRate != nil {
			if err := c.sdr.SetSampleRate(a.TunerID, *a.SampleRate); err != nil {
				c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
				return
			}
			done = append(done, "sampleRate")
		}
		if a.AutoPpm != nil {
			if err := c.sdr.SetAutoPPM(a.TunerID, *a.AutoPpm); err != nil {
				c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
				return
			}
			done = append(done, "autoPpm")
		}
		if a.Frequency != nil {
			if err := c.sdr.SetFrequency(a.TunerID, *a.Frequency); err != nil {
				c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
				return
			}
			done = append(done, "frequency")
		}
		if a.PPM != nil {
			if err := c.sdr.SetPPM(a.TunerID, *a.PPM); err != nil {
				c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
				return
			}
			done = append(done, "ppm")
		}
		// Gain: a device-shaped gainParams object takes precedence (multi-axis
		// devices); otherwise the scalar gain path is used (back-compat).
		if len(a.GainParams) > 0 {
			var gp map[string]any
			if err := json.Unmarshal(a.GainParams, &gp); err != nil {
				c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "bad gainParams: " + err.Error()})
				return
			}
			if len(gp) > 0 {
				if err := c.sdr.SetGainParams(a.TunerID, gp); err != nil {
					c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
					return
				}
				done = append(done, "gain")
			}
		} else if a.Gain != nil {
			if err := c.sdr.SetGain(a.TunerID, *a.Gain); err != nil {
				c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
				return
			}
			done = append(done, "gain")
		}
		if len(done) == 0 {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "no tuner parameters provided"})
			return
		}
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: true, Message: "set " + strings.Join(done, ", ") + " on " + a.TunerID})

	case "startChannel", "stopChannel":
		var a struct {
			ChannelID   int    `json:"channelId"`
			ChannelName string `json:"channelName"`
		}
		_ = json.Unmarshal(cmd.Args, &a)

		// SDR-Trunk reassigns channel ids on every playlist reload, so an id the UI
		// cached before a Save & sync is stale ("channel not found"). Resolve the
		// CURRENT id against the live channel list — by name first (stable across
		// reloads), then the given id — before starting/stopping.
		id := a.ChannelID
		if chans, _, cerr := c.sdr.Channels(); cerr == nil {
			byName, byID := -1, -1
			for _, ch := range chans {
				if a.ChannelName != "" && ch.Name == a.ChannelName {
					byName = ch.ID
				}
				if ch.ID == a.ChannelID {
					byID = ch.ID
				}
			}
			if byName >= 0 {
				id = byName
			} else if byID >= 0 {
				id = byID
			}
		}

		var err error
		if cmd.Action == "startChannel" {
			err = c.sdr.StartChannel(id)
		} else {
			err = c.sdr.StopChannel(id)
		}
		if err != nil {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
			return
		}
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: true, Message: cmd.Action + " ok"})

	case "reloadPlaylist":
		if err := c.sdr.ReloadPlaylist(); err != nil {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: err.Error()})
			return
		}
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: true, Message: "playlist reloaded"})

	case "update":
		// ACK IMMEDIATELY, then run the update in the background. A real update
		// downloads ~90MB of components and then self-updates + re-execs (which
		// drops this WS) — that far exceeds the staff command timeout, so waiting
		// to reply made the UI report "update failed" even though it succeeded.
		// Confirm "started" now; the outcome is visible via the node's reported
		// versions (and the agent log).
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: true, Message: "update started"})
		go func() {
			msg, ok := c.runUpdateCheck("cmd")
			log.Printf("wsclient: manual update finished: ok=%v — %s", ok, msg)
		}()

	case "surveySites":
		// ACK IMMEDIATELY, then survey in the background: a survey runs for
		// minutes (one measurement window per wave of candidates), far beyond
		// the staff command timeout. Progress rides the status frame and the
		// results are POSTed to the backend when it finishes.
		var req sitesurvey.Request
		if err := json.Unmarshal(cmd.Args, &req); err != nil || len(req.Candidates) == 0 {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "no survey candidates"})
			return
		}
		if c.surveyRunner == nil {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "site surveys are not available on this node"})
			return
		}
		if !c.surveyRunning.CompareAndSwap(false, true) {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "a survey is already running"})
			return
		}
		sctx, scancel := context.WithTimeout(context.Background(), surveyMaxDuration)
		c.surveyMu.Lock()
		c.surveyCancel = scancel
		c.surveyMu.Unlock()
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{
			OK: true, Message: fmt.Sprintf("survey started (%d sites)", len(req.Candidates)),
		})
		go func() {
			defer func() {
				// A panic in here would take the whole agent with it, and with
				// it the node's feed — over a survey, which is the least
				// important thing this process does. The deferred restore
				// inside Run still unwinds, so the node's own channels come
				// back either way; this just stops one from killing the rest.
				if rec := recover(); rec != nil {
					log.Printf("sitesurvey: survey panicked, node restored and survey abandoned: %v", rec)
				}
				scancel()
				c.surveyMu.Lock()
				c.surveyCancel = nil
				c.surveyMu.Unlock()
				c.surveyRunning.Store(false)
			}()
			c.surveyRunner.Run(sctx, req)
		}()

	case "surveyCancel":
		c.surveyMu.Lock()
		cancel := c.surveyCancel
		c.surveyMu.Unlock()
		if cancel == nil {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "no survey is running"})
			return
		}
		// The runner restores the node's real configuration on its way out and
		// reports whatever it had measured.
		cancel()
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: true, Message: "survey cancelling"})

	case "pushConfig":
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "not implemented in this build"})

	case "logs":
		// Tail the last N lines of a component's log file (sdrtrunk | rdio) for the
		// staff node page. Read-only; the files live under <dataDir>/logs/<comp>.log.
		var a struct {
			Component string `json:"component"`
			Lines     int    `json:"lines"`
		}
		_ = json.Unmarshal(cmd.Args, &a)
		comp := strings.TrimSpace(a.Component)
		if comp != "sdrtrunk" && comp != "rdio" {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "unknown component: " + comp})
			return
		}
		n := a.Lines
		if n <= 0 || n > 200 {
			n = 20
		}
		lines, err := tailLogLines(filepath.Join(c.cfg.DataDir, "logs", comp+".log"), n)
		if err != nil {
			c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Component: comp, Message: "read log: " + err.Error()})
			return
		}
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{
			OK: true, Component: comp, Lines: lines, Message: fmt.Sprintf("%d line(s)", len(lines)),
		})

	default:
		c.reply(conn, env.ID, protocol.TypeCmdResult, protocol.CmdResult{OK: false, Message: "unknown action: " + cmd.Action})
	}
}

// tailLogLines returns the last n non-empty-trimmed lines of the file at path,
// oldest-first. It reads only the trailing window of the file (logs rotate at
// 10 MiB) so a large log doesn't cost a full read. Returns an empty slice (not
// an error) when the file doesn't exist yet — the component may not have logged.
func tailLogLines(path string, n int) ([]string, error) {
	const window = 128 << 10 // last 128 KiB is plenty for a few hundred lines
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	start := int64(0)
	if size > window {
		start = size - window
	}
	if _, err := f.Seek(start, 0); err != nil {
		return nil, err
	}
	buf := make([]byte, size-start)
	if _, err := io.ReadFull(f, buf); err != nil {
		return nil, err
	}

	text := string(buf)
	// Drop a partial first line when we seeked into the middle of the file.
	if start > 0 {
		if i := strings.IndexByte(text, '\n'); i >= 0 {
			text = text[i+1:]
		}
	}
	raw := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	out := make([]string, 0, len(raw))
	for _, ln := range raw {
		if strings.TrimSpace(ln) != "" {
			out = append(out, ln)
		}
	}
	if len(out) > n {
		out = out[len(out)-n:]
	}
	return out, nil
}

// reply sends a typed response echoing the incoming correlation id.
func (c *Client) reply(conn *websocket.Conn, id, t string, data any) {
	if err := c.writeType(conn, t, data, id); err != nil {
		log.Printf("wsclient: reply write failed: %v", err)
	}
}

// sendReply writes a correlated response to the CURRENT connection (not a
// captured conn), for replies produced asynchronously (e.g. after an update
// check) that may complete after a reconnect. It no-ops if no socket is up.
func (c *Client) sendReply(id, t string, data any) {
	b, err := protocol.Marshal(t, data, id)
	if err != nil {
		log.Printf("wsclient: sendReply marshal failed: %v", err)
		return
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	conn := c.conn
	if conn == nil {
		return
	}
	_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
	if werr := conn.WriteMessage(websocket.TextMessage, b); werr != nil {
		log.Printf("wsclient: sendReply write failed: %v", werr)
	}
}

// updateLoop runs an update check shortly after start and then every
// updateInterval, for the process lifetime. Best-effort and placeholder-safe.
func (c *Client) updateLoop(ctx context.Context) {
	if !sleepCtx(ctx, updateInitialDelay) {
		return
	}
	c.runUpdateCheck("startup")

	t := time.NewTicker(updateInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.runUpdateCheck("periodic")
		}
	}
}

// runUpdateCheck fetches the update manifest, ensures managed components are
// installed at the advertised versions, and self-updates the agent when a newer
// build is available. It returns a human-readable summary (used as the cmdResult
// message for an "update" cmd). Checks are serialized by updateMu.
//
// PLACEHOLDER-SAFE: with the live placeholder manifest (empty sha256 / stub
// urls) EnsureComponent installs nothing and StageAgentUpdate returns
// ErrNothingToDo, so this reports "no update available" and does no downloads.
func (c *Client) runUpdateCheck(reason string) (string, bool) {
	c.updateMu.Lock()
	defer c.updateMu.Unlock()

	hadError := false

	// Update-stage events: the fleet page renders these as "Checking for
	// update" / "Fetching update" / "Installing & restarting", and the final
	// "done" clears the badge so a quiet periodic check doesn't linger.
	// Best-effort — a dropped frame only costs display fidelity.
	stage := ""
	setStage := func(st string, detail map[string]any) {
		if stage == st {
			return
		}
		stage = st
		if detail == nil {
			detail = map[string]any{}
		}
		detail["kind"] = "updating"
		detail["stage"] = st
		_ = c.sendMessage(protocol.TypeEvent, detail)
	}
	setStage("checking", map[string]any{"reason": reason})

	m, err := update.FetchManifest(c.cfg.ServerURL, c.cfg.NodeToken)
	if err != nil {
		log.Printf("wsclient: update(%s): manifest fetch failed: %v", reason, err)
		setStage("done", nil)
		return "update check failed: " + err.Error(), false
	}

	// The manual "update" command always applies; the AUTOMATIC triggers
	// (startup / the 6h periodic ticker) must respect the server's global
	// auto-update switch. We always FETCH the manifest above (so the flag is
	// read), but when auto-update is paused we don't APPLY component/agent
	// updates on an automatic pass.
	manual := reason == "cmd"
	if !manual && m.AutoUpdate != nil && !*m.AutoUpdate {
		log.Printf("wsclient: update(%s): auto-update paused by server; skipping", reason)
		setStage("done", nil)
		return "auto-update paused by server; skipping", true
	}

	var parts []string
	componentChanged := false // a component was updated on disk but the live process is still the old build

	// Managed components (best-effort; a failure never aborts the check).
	for _, ce := range []struct {
		name string
		spec update.ComponentSpec
	}{
		{"sdrtrunk", m.SDRTrunk},
		{"rdio", m.Rdio},
	} {
		if update.NeedsInstall(ce.name, ce.spec, c.cfg.DataDir) {
			// A long download is about to start (the sdrtrunk runtime runs to
			// hundreds of MB) — say so before it begins, not after.
			setStage("fetching", map[string]any{"component": ce.name, "version": strings.TrimSpace(ce.spec.Version)})
		}
		inst, cerr := update.EnsureComponent(ce.name, ce.spec, c.cfg.DataDir)
		switch {
		case cerr != nil:
			log.Printf("wsclient: update(%s): %s: %v", reason, ce.name, cerr)
			parts = append(parts, ce.name+": error")
			hadError = true
		case inst == nil:
			parts = append(parts, ce.name+": not installed")
		default:
			// EnsureComponent only downloads + flips the current.txt pointer; the
			// live process keeps running the version it was launched with. If the
			// installed version now differs from what's RUNNING, a restart is
			// required to actually run the new build (the supervisor's launch path
			// is version-pinned at startup, so only re-resolving it via a process
			// restart picks up the new runtime + reaps the old one via KillStale).
			if inst.Version != c.runningComp[ce.name] {
				log.Printf("wsclient: update(%s): %s updated %q -> %q on disk; restart required to run it",
					reason, ce.name, c.runningComp[ce.name], inst.Version)
				parts = append(parts, ce.name+" v"+inst.Version+" (restart pending)")
				componentChanged = true
			} else {
				parts = append(parts, ce.name+" v"+inst.Version)
			}
		}
	}

	// Agent self-update.
	if update.NeedsAgentUpdate(m.Agent) {
		setStage("fetching", map[string]any{"component": "agent", "version": strings.TrimSpace(m.Agent.Version)})
	}
	pending, newVer, serr := update.StageAgentUpdate(m.Agent, c.cfg.DataDir)
	switch {
	case errors.Is(serr, update.ErrNothingToDo):
		parts = append(parts, "agent: no update available")
	case serr != nil:
		log.Printf("wsclient: update(%s): stage agent: %v", reason, serr)
		parts = append(parts, "agent: update error")
		hadError = true
	default:
		log.Printf("wsclient: update(%s): staged agent v%s; swapping + restarting", reason, newVer)
		parts = append(parts, "agent: updating to v"+newVer+", restarting")
		setStage("installing", map[string]any{"component": "agent", "version": newVer})
		// Swap on a short delay so any pending cmd ack flushes before this
		// process re-execs / exits. Guard with a one-shot CAS: two updates within
		// the delay window must not each spawn a SwapAndRestart (the second helper's
		// move-into-place would spin forever on an already-consumed pending file).
		if c.swapScheduled.CompareAndSwap(false, true) {
			go func() {
				time.Sleep(1 * time.Second)
				if swerr := update.SwapAndRestart(pending); swerr != nil {
					log.Printf("wsclient: update: swap + restart failed: %v", swerr)
					c.swapScheduled.Store(false) // allow a retry if the swap didn't take
				}
			}()
		} else {
			log.Printf("wsclient: update(%s): swap already scheduled; skipping duplicate", reason)
		}
	}

	// A component was downloaded but the live process is still the old build.
	// Restart the agent so main() re-resolves the new version-pinned launch path
	// and KillStale reaps the stale JVM (a plain sup.Restart would relaunch the
	// OLD captured path). Skip if the agent self-update above already claimed the
	// restart (it will re-exec and re-resolve everything anyway).
	// update.RestartAgent is the platform-correct way out — the same one
	// rebootAgent uses.
	if componentChanged {
		setStage("installing", nil)
		if c.swapScheduled.CompareAndSwap(false, true) {
			log.Printf("wsclient: update(%s): restarting agent to launch updated component(s)", reason)
			go func() {
				time.Sleep(1 * time.Second) // let the cmd-ack / summary flush first
				update.RestartAgent("updated component(s) need a fresh launch path", 0)
			}()
		} else {
			log.Printf("wsclient: update(%s): restart already scheduled (agent self-update); component will run after it", reason)
		}
	}

	// Nothing is restarting: clear the badge. (When an install IS pending the
	// restart/reconnect path retires the badge instead.)
	if stage != "installing" {
		setStage("done", nil)
	}

	summary := strings.Join(parts, "; ")
	log.Printf("wsclient: update(%s): %s", reason, summary)
	return summary, !hadError
}

// sendMessage writes a typed, id-less frame to the current connection under the
// write mutex. Unlike writeType it targets c.conn (not a captured conn), so an
// async config ack sent after a reconnect lands on the live socket (or fails
// harmlessly if none is up).
func (c *Client) sendMessage(t string, data any) error {
	b, err := protocol.Marshal(t, data, "")
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	conn := c.conn
	if conn == nil {
		return errors.New("wsclient: no active connection")
	}
	_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
	return conn.WriteMessage(websocket.TextMessage, b)
}

// loadAppliedVersion reads the persisted applied config version into memory.
func (c *Client) loadAppliedVersion() {
	b, err := os.ReadFile(c.cfg.AppliedConfigVersionPath())
	if err != nil {
		return
	}
	c.setAppliedVersion(strings.TrimSpace(string(b)))
}

func (c *Client) setAppliedVersion(v string) {
	c.verMu.Lock()
	c.appliedVersion = v
	c.verMu.Unlock()
}

func (c *Client) getAppliedVersion() string {
	c.verMu.Lock()
	defer c.verMu.Unlock()
	return c.appliedVersion
}

// appliedVersionPtr returns a pointer to the applied version for the status
// frame, or nil when nothing has been applied yet.
func (c *Client) appliedVersionPtr() *string {
	v := c.getAppliedVersion()
	if v == "" {
		return nil
	}
	return &v
}

// persistAppliedVersion atomically writes the applied config version so it
// survives restarts and is reported in the next hello.
func (c *Client) persistAppliedVersion(v string) error {
	path := c.cfg.AppliedConfigVersionPath()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(v), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// persistAppliedPayload atomically writes the full config payload so the agent can
// re-render the playlist at startup (before launching SDR-Trunk). Persisted
// whenever the PLAYLIST stage succeeded — even if the rdio stage failed — so the
// pre-launch playlist stays current regardless of a flaky local rdio.
func (c *Client) persistAppliedPayload(raw []byte) error {
	path := c.cfg.AppliedConfigPath()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// writeType serializes and writes a frame under the write mutex.
func (c *Client) writeType(conn *websocket.Conn, t string, data any, id string) error {
	b, err := protocol.Marshal(t, data, id)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
	return conn.WriteMessage(websocket.TextMessage, b)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func jitter(d time.Duration) time.Duration {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return d
	}
	frac := float64(uint16(b[0])<<8|uint16(b[1])) / 65535.0
	return d + time.Duration(float64(d)*0.25*frac)
}

// localIP is the LAN address this machine would route out through — found by
// opening a UDP "connection" (no packet is ever sent; UDP dial just resolves
// the local endpoint) and reading its local address. Display only: the
// backend stores it so owners and staff can find the box on its own network.
// Empty on any error; a node with no route simply reports nothing.
func localIP() string {
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		return ""
	}
	defer conn.Close()
	if a, ok := conn.LocalAddr().(*net.UDPAddr); ok && a.IP != nil {
		return a.IP.String()
	}
	return ""
}
