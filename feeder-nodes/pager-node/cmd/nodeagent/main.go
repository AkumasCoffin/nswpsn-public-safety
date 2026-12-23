// Command nodeagent-pager is the pager feeder node agent. It detects RTL-SDR
// dongles, renders a reader.sh for each (rtl_fm | multimon-ng | curl for one
// frequency, or rtl_sdr | channelize | one multimon-ng per frequency when a
// dongle carries several), supervises them, runs a localhost HTTP listener that receives the decoded
// POCSAG lines, buffers normalized messages to a disk queue, drains them to the
// backend relay, and maintains a control WebSocket to the backend.
//
// It shares the radio agent's OS-service integration (github.com/kardianos/
// service): install/uninstall/start/stop manage a "nswpsn-node" system service,
// and "run" works both under a service manager and as a plain foreground process.
// Unlike the radio agent it manages no external installs — the readers drive
// system-installed rtl_fm/multimon-ng/curl — so it only self-updates its own
// binary.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kardianos/service"

	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/enrol"

	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/agentcfg"
	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/channelize"
	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/queue"
	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/relay"
	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/supervise"
	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/update"
	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/version"
	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/wsclient"
)

// serviceName is the OS service identifier used by install/start/etc. It matches
// the name the self-update helper restarts. The pager node runs on its own
// machine, so sharing the radio agent's service name is fine (no conflict).
const serviceName = "nswpsn-node"

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[nodeagent-pager] ")

	// Global --config flag can appear anywhere; parse it out manually so we can
	// keep simple subcommand dispatch without cobra.
	args, configPath := extractConfigFlag(os.Args[1:])

	cmd := "run"
	if len(args) > 0 {
		cmd = args[0]
	}

	switch cmd {
	case "run":
		if err := runService(configPath); err != nil {
			log.Fatalf("fatal: %v", err)
		}
	case "version":
		fmt.Println(version.String())
		// deploy.sh reads this line to rebuild when the signing key changed.
		if update.SigningEnabled() {
			fmt.Println("update-signing-key " + update.SigningPublicKey)
		} else {
			fmt.Println("update-signing-key none")
		}
	case "install", "uninstall", "start", "stop":
		if err := controlService(cmd, configPath); err != nil {
			log.Fatalf("%s: %v", cmd, err)
		}
		fmt.Printf("%s: ok (service %q)\n", cmd, serviceName)
	case "channelize":
		os.Exit(runChannelize(args[1:]))
	default:
		fmt.Printf("unknown command %q\n", cmd)
		fmt.Println("usage: nodeagent-pager [--config <path>] <run|version|install|uninstall|start|stop>")
		os.Exit(2)
	}
}

// runChannelize is the middle of a multi-frequency reader.sh, between rtl_sdr
// and one multimon-ng per frequency (see internal/channelize):
//
//	channelize <sampleRate> <centreHz> <chanHz> <outPath> [<chanHz> <outPath> ...]
//
// It reads rtl_sdr's I/Q on stdin and writes each channel's 22050 Hz audio to
// its outPath, which the script fills with a bash process substitution
// (/dev/fd/N). It lives in the agent binary so a node needs nothing installed
// beyond what the plain reader already uses, and it updates with the agent.
func runChannelize(args []string) int {
	log.SetPrefix("[channelize] ")
	if len(args) < 4 || len(args)%2 != 0 {
		log.Printf("usage: nodeagent-pager channelize <sampleRate> <centreHz> <chanHz> <outPath> [<chanHz> <outPath> ...]")
		return 2
	}
	rate, err := strconv.Atoi(args[0])
	if err != nil {
		log.Printf("bad sample rate %q: %v", args[0], err)
		return 2
	}
	centre, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		log.Printf("bad centre frequency %q: %v", args[1], err)
		return 2
	}
	var chans []int64
	var outs []io.Writer
	for i := 2; i < len(args); i += 2 {
		hz, err := strconv.ParseInt(args[i], 10, 64)
		if err != nil {
			log.Printf("bad channel frequency %q: %v", args[i], err)
			return 2
		}
		f, err := os.OpenFile(args[i+1], os.O_WRONLY, 0)
		if err != nil {
			log.Printf("open output for %d Hz: %v", hz, err)
			return 1
		}
		defer f.Close()
		chans = append(chans, hz)
		outs = append(outs, f)
	}
	log.Printf("splitting %d channel(s) around %.4f MHz at %d S/s", len(chans), float64(centre)/1e6, rate)
	if err := channelize.Run(bufio.NewReaderSize(os.Stdin, 1<<20), rate, centre, chans, outs); err != nil {
		log.Printf("stopped: %v", err)
		return 1
	}
	log.Printf("input ended")
	return 0
}

// extractConfigFlag pulls out "--config <path>" / "--config=path" from args,
// returning the remaining args and the resolved config path (default beside exe).
func extractConfigFlag(in []string) ([]string, string) {
	configPath := ""
	var rest []string
	for i := 0; i < len(in); i++ {
		a := in[i]
		switch {
		case a == "--config" || a == "-config":
			if i+1 < len(in) {
				configPath = in[i+1]
				i++
			}
		case len(a) > 9 && a[:9] == "--config=":
			configPath = a[9:]
		case len(a) > 8 && a[:8] == "-config=":
			configPath = a[8:]
		default:
			rest = append(rest, a)
		}
	}
	if configPath == "" {
		configPath = defaultConfigPath()
	}
	return rest, configPath
}

// defaultConfigPath is agent.yaml next to the executable.
func defaultConfigPath() string {
	exe, err := os.Executable()
	if err != nil {
		return "agent.yaml"
	}
	return filepath.Join(filepath.Dir(exe), "agent.yaml")
}

// ---- service integration ----------------------------------------------------

// program implements service.Interface. Start launches the agent's run logic on
// a goroutine (Start must not block); Stop cancels its context and waits briefly
// for a graceful shutdown.
type program struct {
	configPath string
	cancel     context.CancelFunc
	done       chan struct{}
}

func (p *program) Start(s service.Service) error {
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.done = make(chan struct{})
	go func() {
		defer close(p.done)
		if err := runAgent(ctx, p.configPath); err != nil {
			log.Printf("agent run ended with error: %v", err)
			// A dead component (the relay could not bind its port) leaves a
			// process that looks alive to systemd but forwards nothing. Exit
			// non-zero so Restart=always brings up a fresh one that retries.
			var ce componentError
			if errors.As(err, &ce) {
				os.Exit(1)
			}
		}
	}()
	return nil
}

func (p *program) Stop(s service.Service) error {
	if p.cancel != nil {
		p.cancel()
	}
	if p.done != nil {
		select {
		case <-p.done:
		case <-time.After(12 * time.Second):
			log.Printf("service: graceful stop timed out")
		}
	}
	return nil
}

// newService builds the kardianos service handle and its program for the given
// config path. The service is registered to run "nodeagent-pager run --config <abs>".
func newService(configPath string) (service.Service, *program, error) {
	cfgArg := configPath
	if abs, err := filepath.Abs(configPath); err == nil {
		cfgArg = abs
	}
	prg := &program{configPath: cfgArg}
	svcConfig := &service.Config{
		Name:        serviceName,
		DisplayName: "NSW PSN Pager Feeder Node",
		Description: "Captures POCSAG pager traffic via RTL-SDR and relays decoded messages to the NSW PSN backend.",
		Arguments:   []string{"run", "--config", cfgArg},
	}
	s, err := service.New(prg, svcConfig)
	return s, prg, err
}

// runService serves the "run" command. service.Run handles BOTH modes: under a
// service manager it blocks serving Start/Stop; interactively
// (service.Interactive()==true) it runs Start, waits for an OS interrupt, then
// Stop. If the service infrastructure is unavailable we fall back to running the
// agent inline in the foreground.
func runService(configPath string) error {
	s, _, err := newService(configPath)
	if err != nil {
		log.Printf("service infra unavailable (%v); running inline in foreground", err)
		return runForeground(configPath)
	}
	if service.Interactive() {
		log.Printf("running interactively (foreground); Ctrl+C to stop")
	} else {
		log.Printf("running under service manager as %q", serviceName)
	}
	return s.Run()
}

// runForeground runs the agent directly with signal-based cancellation, used
// only when the service library can't construct a service handle.
func runForeground(configPath string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runAgent(ctx, configPath)
}

// controlService runs install/uninstall/start/stop against the OS service
// manager.
func controlService(action, configPath string) error {
	s, _, err := newService(configPath)
	if err != nil {
		return err
	}
	return service.Control(s, action)
}

// ---- agent run --------------------------------------------------------------

func runAgent(ctx context.Context, configPath string) error {
	cfg, err := agentcfg.Load(configPath)
	if err != nil {
		return err
	}
	log.Printf("config loaded: server=%s ws=%s install=%s relay=%s data=%s",
		cfg.ServerURL, cfg.WSURL, cfg.InstallID, cfg.RelayAddr, cfg.DataDir)

	// A fresh install arrives with an enrolment code and no token. Trade it now,
	// before the updater, the WS client or the uploader ask for a credential —
	// every one of them would otherwise spend its first minutes being refused.
	//
	// Retried, because a node can easily boot before its network is up, and an
	// install that needs running twice for that reason is a poor experience. A
	// PERMANENT refusal (unknown or expired code) stops the loop: only the
	// operator can fix that, by downloading the installer again.
	if strings.TrimSpace(cfg.NodeToken) == "" && strings.TrimSpace(cfg.EnrolCode) != "" {
		log.Printf("enrol: no token yet — trading the enrolment code for one")
		for attempt := 1; ; attempt++ {
			token, eerr := enrol.Exchange(cfg.ServerURL, cfg.EnrolCode, cfg.InstallID, cfg.Kind, version.UserAgent())
			if eerr == nil {
				if serr := cfg.SetNodeToken(configPath, token); serr != nil {
					// The token works but could not be saved, so the next start
					// would try to enrol again with a code that is now spent.
					// Say so loudly; the agent still runs for this session.
					log.Printf("enrol: token received but could NOT be saved to %s (%v) — "+
						"this node will need a fresh installer if it restarts", configPath, serr)
					cfg.NodeToken = token
				} else {
					log.Printf("enrol: enrolled successfully; token saved")
				}
				break
			}
			var perm *enrol.ErrPermanent
			if errors.As(eerr, &perm) {
				log.Printf("enrol: %s", perm.Msg)
				log.Printf("enrol: this installer cannot enrol. Download a new one from the Feeder page and run it.")
				break
			}
			wait := time.Duration(attempt) * 5 * time.Second
			if wait > 60*time.Second {
				wait = 60 * time.Second
			}
			log.Printf("enrol: %v — retrying in %s", eerr, wait)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(wait):
			}
		}
	}

	// Disk-backed queue.
	q, err := queue.Open(cfg.QueueDir(), 0, 0)
	if err != nil {
		return fmt.Errorf("open queue: %w", err)
	}
	log.Printf("queue opened at %s (depth=%d)", cfg.QueueDir(), q.Depth())

	// Reap any reader pipeline left running by a previous agent (a re-exec
	// self-update keeps the PID/cgroup, so an orphaned rtl_fm survives holding a
	// dongle open — SDR detection below would then fail to acquire it). Match on
	// OUR reader-scripts directory path (unique to this agent's data dir), NOT a
	// generic "rtl_fm"/"multimon-ng" — otherwise we'd kill an unrelated SDR tool
	// on the same box (e.g. the operator's own Pagermon). KillStale kills the
	// matched bash reader's whole process group so its rtl_fm/multimon children go
	// with it.
	readersDir := filepath.Join(cfg.DataDir, "readers")
	if n := supervise.KillStale([]string{readersDir}); n > 0 {
		log.Printf("startup: reaped stale reader group(s) before launch (%d)", n)
	}

	// Fetch the update manifest best-effort. The pager agent has no managed
	// components, so this is purely informational at startup (the WS client runs
	// the actual self-update loop). Offline / placeholder manifest is a graceful
	// no-op.
	if manifest, merr := update.FetchManifest(cfg.ServerURL, cfg.NodeToken); merr != nil {
		log.Printf("update: manifest fetch failed (%v); self-update will retry on the WS update loop", merr)
	} else {
		log.Printf("update: manifest reachable (agent channel v%q)", manifest.Agent.Version)
	}

	// Replay the LAST applied config on boot so the node resumes the frequency it
	// was actually running (e.g. a Fire & Rescue primary) rather than the default
	// NSW-RFS-first order. The backend won't re-push when the reported version
	// matches, so booting on the default would silently strand the node on the
	// wrong frequency. Falls back to the default plan only on a fresh install.
	boot := wsclient.PagerConfig{CaptureEnabled: true, FeedEnabled: true}
	if persisted, ok := wsclient.LoadPersistedConfig(cfg); ok {
		boot = persisted
		log.Printf("readers: resuming last applied config (version %q, %d freq, capture=%t feed=%t)",
			persisted.ConfigVersion, len(persisted.Frequencies), persisted.CaptureEnabled, persisted.FeedEnabled)
	} else {
		log.Printf("readers: no persisted config; starting on default frequency plan until backend pushes")
	}

	// Reader manager: detect SDRs, prepare the ones the boot plan uses, and start
	// readers from it. It owns its own supervisor and is (re)driven by configPush.
	readerMgr := newReaderManager(ctx, cfg.DataDir, cfg.RelayAddr, boot)
	if err := readerMgr.Apply(boot); err != nil {
		log.Printf("readers: initial apply failed: %v", err)
	}

	// Localhost listener receiving decoded pager lines from the reader scripts.
	listener := relay.New(cfg.RelayAddr, q)

	// Node-side record of every decoded page: <data>/logs/messages.log,
	// rotating at the same bound as the reader logs. Best-effort — a failure
	// to open it must never stop capture.
	if msgLog, err := supervise.NewLogWriter(filepath.Join(cfg.LogsDir(), "messages.log")); err != nil {
		log.Printf("messages log unavailable: %v", err)
	} else {
		listener.SetMessageLog(msgLog)
		defer msgLog.Close()
	}

	// WS control client. The reader manager is both the config applier and the
	// status provider (reader component states).
	ws := wsclient.New(cfg, q, readerMgr, readerMgr.Status)

	// The monitor-audio tap (reader tee -> relay /audio) forwards framed PCM up
	// the WS as binary frames; the backend relays them to subscribed staff.
	listener.SetAudioSink(func(b []byte) { _ = ws.SendBinary(b) })

	// The queue sender POSTs each buffered message to the backend relay.
	sender := newSender(cfg)

	// Launch the long-lived goroutines.
	var runErr error
	errCh := make(chan error, 1)
	go func() {
		if lerr := listener.Run(ctx); lerr != nil {
			errCh <- fmt.Errorf("relay listener: %w", lerr)
		}
	}()
	go q.RunSender(ctx, pagerBatchMax, sender.sendBatch)
	go ws.Run(ctx)

	log.Printf("nodeagent-pager running")

	select {
	case <-ctx.Done():
		log.Printf("shutdown signal received; stopping...")
	case e := <-errCh:
		log.Printf("component error: %v", e)
		runErr = componentError{e}
	}

	// Give in-flight graceful shutdowns a brief moment.
	time.Sleep(300 * time.Millisecond)
	log.Printf("stopped")
	return runErr
}

// componentError marks a run that ended because a long-lived component died,
// not because it was asked to stop.
type componentError struct{ err error }

func (e componentError) Error() string { return e.err.Error() }
func (e componentError) Unwrap() error { return e.err }

// sender POSTs buffered pager messages to ${server_url}/api/node-ingest/pager-upload.
type sender struct {
	url        string
	token      string
	installID  string
	httpClient *http.Client
}

func newSender(cfg *agentcfg.Config) *sender {
	return &sender{
		url:       cfg.ServerURL + "/api/node-ingest/pager-upload",
		token:     cfg.NodeToken,
		installID: cfg.InstallID,
		httpClient: &http.Client{
			Timeout: 60 * time.Second,
		},
	}
}

// pagerBatchMax mirrors the backend's PAGER_BATCH_MAX. One batch costs one
// HTTP round trip instead of one per message, which is what makes a post-
// outage backlog drain in seconds-per-thousand rather than minutes.
const pagerBatchMax = 25

// sendBatch delivers up to pagerBatchMax queued messages in one POST and
// returns one SendResult per item, by index.
//
// A single item goes over the ORIGINAL single-message wire shape, so the
// steady state (and any backend that predates batching) behaves exactly as
// agent 0.1.19 did. Batches use { "messages": [...] } and the backend answers
// 200 with per-item results; a backend that doesn't know that shape answers
// 400, and the batch falls back to sending its items one at a time.
func (s *sender) sendBatch(items []queue.Item) []queue.SendResult {
	if len(items) == 1 {
		return []queue.SendResult{s.send(items[0].ContentType, items[0].Body)}
	}

	// Splice the stored bodies directly: each is the complete JSON object this
	// agent wrote at enqueue time, so the batch is valid JSON by construction.
	var buf bytes.Buffer
	buf.WriteString(`{"messages":[`)
	for i, it := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(it.Body)
	}
	buf.WriteString(`]}`)

	req, err := http.NewRequest(http.MethodPost, s.url, bytes.NewReader(buf.Bytes()))
	if err != nil {
		log.Printf("sender: build batch request failed: %v", err)
		return allResults(len(items), queue.SendRetry)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Node-Token", s.token)
	req.Header.Set("X-Node-Install", s.installID)
	setNodeTime(req)
	req.Header.Set("User-Agent", version.UserAgent())

	resp, err := s.httpClient.Do(req)
	if err != nil {
		log.Printf("sender: batch POST failed (will retry): %v", err)
		return allResults(len(items), queue.SendRetry)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	switch resp.StatusCode {
	case http.StatusOK:
		// fall through to the per-item results below
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		// A backend without batch support (or a cap mismatch) — deliver this
		// batch the old way rather than stalling on it.
		log.Printf("sender: batch rejected with %d — falling back to single sends", resp.StatusCode)
		out := make([]queue.SendResult, len(items))
		for i, it := range items {
			out[i] = s.send(it.ContentType, it.Body)
		}
		return out
	case http.StatusUnauthorized, http.StatusForbidden:
		log.Printf("sender: dropping batch (server returned %d — retry is futile)", resp.StatusCode)
		return allResults(len(items), queue.SendDrop)
	default:
		// 404 included: a backend mid-deploy, not a verdict on these pages (see send).
		log.Printf("sender: batch got %d (will retry)", resp.StatusCode)
		return allResults(len(items), queue.SendRetry)
	}

	var body struct {
		Results []struct {
			OK bool `json:"ok"`
		} `json:"results"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil || len(body.Results) != len(items) {
		// An unreadable or mismatched answer after a 200: the server may have
		// processed some or all of it, but guessing which would either lose
		// messages or invent them. Retry everything — Pagermon tolerates a
		// duplicate far better than the network tolerates a loss.
		log.Printf("sender: batch answer unreadable (err=%v, results=%d/%d) — retrying all", err, len(body.Results), len(items))
		return allResults(len(items), queue.SendRetry)
	}
	out := make([]queue.SendResult, len(items))
	for i, r := range body.Results {
		if r.OK {
			out[i] = queue.SendOK
		} else {
			out[i] = queue.SendRetry
		}
	}
	return out
}

// setNodeTime sends this node's clock as the request leaves, so the backend can
// tell a page's real age: a queue held through a long outage keeps its times,
// and a wrong clock is corrected instead of guessed at.
func setNodeTime(req *http.Request) {
	req.Header.Set("X-Node-Time", time.Now().UTC().Format(time.RFC3339))
}

func allResults(n int, r queue.SendResult) []queue.SendResult {
	out := make([]queue.SendResult, n)
	for i := range out {
		out[i] = r
	}
	return out
}

// send forwards one buffered message and maps the HTTP status to a SendResult:
// 200 -> OK (delete); 400/401/403/411/413 -> Drop (delete, futile to retry:
// the server rejected the message itself); anything else, including 404 (a
// backend mid-deploy or a proxy hiccup, not a verdict on this page), 429 and
// 5xx, or a network error -> Retry (keep + backoff).
func (s *sender) send(contentType string, body []byte) queue.SendResult {
	req, err := http.NewRequest(http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		log.Printf("sender: build request failed: %v", err)
		return queue.SendRetry
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-Node-Token", s.token)
	req.Header.Set("X-Node-Install", s.installID)
	setNodeTime(req)
	req.Header.Set("User-Agent", version.UserAgent())

	resp, err := s.httpClient.Do(req)
	if err != nil {
		log.Printf("sender: POST failed (will retry): %v", err)
		return queue.SendRetry
	}
	// Drain before close so the keep-alive connection can be reused instead of
	// forcing a fresh TCP+TLS handshake per queued message.
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	switch resp.StatusCode {
	case http.StatusOK:
		return queue.SendOK
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden,
		http.StatusLengthRequired, http.StatusRequestEntityTooLarge:
		log.Printf("sender: dropping message (server returned %d — retry is futile)", resp.StatusCode)
		return queue.SendDrop
	default:
		log.Printf("sender: server returned %d (will retry)", resp.StatusCode)
		return queue.SendRetry
	}
}
