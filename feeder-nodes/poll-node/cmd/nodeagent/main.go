// Command nodeagent-poll is the poll node agent. It has no radio and no
// decoder: it holds a control WebSocket to the backend and, when asked, makes
// one request to a free aircraft-data API from this machine's own internet
// connection and sends back what it got. The backend schedules every request;
// the agent never polls on its own.
//
// Running these on several home connections spreads the aggregators' per-IP
// rate limits, so the map gets positions between the server's own polls.
//
// It shares the other agents' OS-service integration (github.com/kardianos/
// service): install/uninstall/start/stop manage a "nswpsn-poll-node" system service,
// and "run" works both under a service manager and as a plain foreground
// process. It only ever self-updates its own binary.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/kardianos/service"

	"github.com/AkumasCoffin/nswpsn-node/poll-node/internal/enrol"

	"github.com/AkumasCoffin/nswpsn-node/poll-node/internal/agentcfg"
	"github.com/AkumasCoffin/nswpsn-node/poll-node/internal/poller"
	"github.com/AkumasCoffin/nswpsn-node/poll-node/internal/update"
	"github.com/AkumasCoffin/nswpsn-node/poll-node/internal/version"
	"github.com/AkumasCoffin/nswpsn-node/poll-node/internal/wsclient"
)

// serviceName is the OS service identifier used by install/start/etc. It matches
// the name the self-update helper restarts (update/swap_windows.go). It is NOT
// the other agents' "nswpsn-node": a poll node is often added to a machine that
// already runs a radio or ADS-B node, and sharing the name would replace it.
const serviceName = "nswpsn-poll-node"

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[nodeagent-poll] ")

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
	default:
		fmt.Printf("unknown command %q\n", cmd)
		fmt.Println("usage: nodeagent-poll [--config <path>] <run|version|install|uninstall|start|stop>")
		os.Exit(2)
	}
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
// config path. The service is registered to run "nodeagent-poll run --config <abs>".
func newService(configPath string) (service.Service, *program, error) {
	cfgArg := configPath
	if abs, err := filepath.Abs(configPath); err == nil {
		cfgArg = abs
	}
	prg := &program{configPath: cfgArg}
	svcConfig := &service.Config{
		Name:        serviceName,
		DisplayName: "AusAware Poll Node",
		Description: "Fetches aircraft positions from free aggregator APIs when the AusAware backend asks, and sends them back.",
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
	log.Printf("config loaded: server=%s ws=%s install=%s data=%s",
		cfg.ServerURL, cfg.WSURL, cfg.InstallID, cfg.DataDir)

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

	// Fetch the update manifest best-effort. Informational at startup — the WS
	// client runs the actual self-update loop. Offline / placeholder manifest
	// is a graceful no-op.
	if manifest, merr := update.FetchManifest(cfg.ServerURL, cfg.NodeToken); merr != nil {
		log.Printf("update: manifest fetch failed (%v); self-update will retry on the WS update loop", merr)
	} else {
		log.Printf("update: manifest reachable (agent channel v%q)", manifest.Agent.Version)
	}

	p := poller.New(version.UserAgent())
	// Resume the last applied switches so a restart does not leave the node
	// idle until the backend next pushes. A fresh install starts off and waits.
	if persisted, ok := wsclient.LoadPersistedConfig(cfg); ok {
		p.SetEnabled(persisted.CaptureEnabled && persisted.FeedEnabled)
		log.Printf("poller: resuming last applied config (version %q, capture=%t feed=%t)",
			persisted.ConfigVersion, persisted.CaptureEnabled, persisted.FeedEnabled)
	} else {
		log.Printf("poller: no persisted config; off until the backend pushes one")
	}

	ws := wsclient.New(cfg, p)
	go ws.Run(ctx)

	log.Printf("nodeagent-poll running")

	<-ctx.Done()
	log.Printf("shutdown signal received; stopping...")
	time.Sleep(300 * time.Millisecond)
	log.Printf("stopped")
	return nil
}
