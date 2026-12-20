// Package agentcfg loads, defaults, and persists the pager node agent's YAML config.
package agentcfg

import (
	"crypto/rand"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// ComponentCfg describes one supervised external process (the dump1090 launcher).
type ComponentCfg struct {
	Enabled bool     `yaml:"enabled"`
	Command string   `yaml:"command"`
	Args    []string `yaml:"args"`
	WorkDir string   `yaml:"work_dir"`

	// Env holds extra environment variables applied on top of the agent's own
	// environment when launching the process. It is set programmatically, not
	// read from YAML.
	Env map[string]string `yaml:"-"`
}

// Config is the full agent configuration.
type Config struct {
	ServerURL string `yaml:"server_url"`
	WSURL     string `yaml:"ws_url"`
	NodeToken string `yaml:"node_token"`
	// EnrolCode is a single-use code written by the installer on a fresh install.
	// The agent trades it for a real node token on first run (see internal/enrol)
	// and clears it. Empty on an already-enrolled agent.
	//
	// This exists so that DOWNLOADING an installer no longer disturbs a running
	// node: the token used to be baked into the script, and since it is hashed at
	// rest and never re-derivable, each download had to mint a new one.
	EnrolCode string `yaml:"enrol_code"`
	InstallID string `yaml:"install_id"`
	// Kind is the node type this agent runs as (radio/pager/adsb). Declared to
	// the backend in hello; defaults to adsb (the only type this agent serves).
	Kind    string `yaml:"kind"`
	DataDir string `yaml:"data_dir"`
	// JSONDir is where the decoder writes aircraft.json / stats.json and the
	// agent reads them. Defaults to a systemd RuntimeDirectory on tmpfs: the
	// decoder rewrites these files once a second, which would wear out an SD
	// card on a Pi within months if it landed on real storage.
	JSONDir string `yaml:"json_dir"`
	// Dump1090Bin is the decoder executable, resolved via PATH when bare.
	Dump1090Bin string `yaml:"dump1090_bin"`

	// Path is where this config was loaded from — tracked so handlers that
	// need to persist back (nodeDelete wiping credentials, for example) can
	// Save without threading a path through every call site. Not serialised.
	Path string `yaml:"-"`
}

const (
	defaultDataDir     = "./data"
	defaultJSONDir     = "/run/nswpsn-adsb"
	defaultDump1090Bin = "dump1090-fa"
)

// Load reads and parses the YAML config at path, applies defaults, generates and
// persists an install_id if missing, derives ws_url from server_url when empty,
// and ensures the data directories exist.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}
	cfg.Path = path

	changed := cfg.applyDefaults()

	// Generate + persist install_id on first run.
	if strings.TrimSpace(cfg.InstallID) == "" {
		id, err := newUUIDv4()
		if err != nil {
			return nil, fmt.Errorf("generate install_id: %w", err)
		}
		cfg.InstallID = id
		changed = true
	}

	if changed {
		if err := cfg.Save(path); err != nil {
			return nil, fmt.Errorf("persist config %q: %w", path, err)
		}
	}

	if err := cfg.ensureDirs(); err != nil {
		return nil, err
	}

	if err := cfg.validateSecurity(); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// validateSecurity enforces transport-security invariants. server_url is the
// self-update integrity anchor: artifact sha256s come from a manifest fetched
// over it, so a plaintext channel lets a network MITM rewrite the manifest AND
// its sha256 together and serve a matching malicious binary → fleet-wide RCE.
// Require https except for a loopback dev server.
func (c *Config) validateSecurity() error {
	if s := strings.TrimSpace(c.ServerURL); s != "" {
		u, err := url.Parse(s)
		if err != nil {
			return fmt.Errorf("invalid server_url %q: %w", s, err)
		}
		if u.Scheme != "https" && !isLoopbackHost(u.Hostname()) {
			return fmt.Errorf(
				"server_url must be https (got %q) — refusing to run the self-updater over an unauthenticated channel",
				s,
			)
		}
	}
	// ws_url carries the node token in its upgrade headers, so it gets the
	// same rule: wss, or a loopback dev server.
	if s := strings.TrimSpace(c.WSURL); s != "" {
		u, err := url.Parse(s)
		if err != nil {
			return fmt.Errorf("invalid ws_url %q: %w", s, err)
		}
		if u.Scheme != "wss" && !isLoopbackHost(u.Hostname()) {
			return fmt.Errorf("ws_url must be wss (got %q) — refusing to send the node token over an unencrypted socket", s)
		}
	}
	return nil
}

// (The pager agent also validates a loopback relay_addr here. This agent has
// no local listener to protect: the decoder writes JSON files and the agent
// reads them, so it opens no ports at all.)

// isLoopbackHost reports whether h is localhost or a loopback IP. Still needed
// above: a dev server on http://127.0.0.1 is exempt from the https rule.
func isLoopbackHost(h string) bool {
	h = strings.TrimSpace(h)
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// applyDefaults fills empty fields with defaults and derives ws_url. It reports
// whether any value was changed (so the caller can decide to persist).
func (c *Config) applyDefaults() bool {
	changed := false

	if strings.TrimSpace(c.Kind) == "" {
		c.Kind = "adsb"
		changed = true
	}
	if strings.TrimSpace(c.JSONDir) == "" {
		c.JSONDir = defaultJSONDir
		changed = true
	}
	if strings.TrimSpace(c.Dump1090Bin) == "" {
		c.Dump1090Bin = defaultDump1090Bin
		changed = true
	}
	if strings.TrimSpace(c.DataDir) == "" {
		c.DataDir = defaultDataDir
		changed = true
	}
	if strings.TrimSpace(c.WSURL) == "" && strings.TrimSpace(c.ServerURL) != "" {
		c.WSURL = deriveWSURL(c.ServerURL)
		changed = true
	}
	return changed
}

// deriveWSURL maps an http(s) base URL to its ws(s) equivalent.
func deriveWSURL(serverURL string) string {
	s := strings.TrimSpace(serverURL)
	switch {
	case strings.HasPrefix(s, "https://"):
		return "wss://" + strings.TrimPrefix(s, "https://")
	case strings.HasPrefix(s, "http://"):
		return "ws://" + strings.TrimPrefix(s, "http://")
	default:
		return s
	}
}

// ensureDirs creates data_dir plus its queue/, logs/ and decoder/ subdirs.
// json_dir is NOT created here: it is a systemd RuntimeDirectory owned by the
// service manager, and the decoder creates it if it is somewhere else.
func (c *Config) ensureDirs() error {
	for _, d := range []string{c.DataDir, c.QueueDir(), c.LogsDir(), c.DecoderDir()} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return fmt.Errorf("create dir %q: %w", d, err)
		}
	}
	return nil
}

// SetNodeToken records a token issued by enrolment and clears the spent code,
// then writes the config back to disk.
//
// Written immediately rather than kept in memory: if the agent dies before
// persisting, the code it spent is already gone server-side, and the install
// would need a fresh download to recover.
func (c *Config) SetNodeToken(path, token string) error {
	c.NodeToken = token
	c.EnrolCode = ""
	return c.Save(path)
}

// QueueDir is the disk queue directory.
func (c *Config) QueueDir() string { return filepath.Join(c.DataDir, "queue") }

// LogsDir is the child-process log directory.
func (c *Config) LogsDir() string { return filepath.Join(c.DataDir, "logs") }

// DecoderDir holds the generated decoder launch script. Its path is unique to
// this agent's data dir, which is what makes it safe for KillStale to match on
// — matching a bare "dump1090" would kill an unrelated decoder the operator
// happens to be running.
func (c *Config) DecoderDir() string { return filepath.Join(c.DataDir, "decoder") }

// AppliedConfigVersionPath is the file recording the config version last
// successfully applied, so the agent can report appliedConfigVersion at hello.
func (c *Config) AppliedConfigVersionPath() string {
	return filepath.Join(c.DataDir, "applied-config-version")
}

// AppliedConfigPath is the file recording the FULL config last successfully
// applied (frequency plan + toggles), so the agent can replay the exact same
// config on boot instead of a hardcoded default. Without this the agent would
// boot on the default frequency order (NSW RFS first) yet still report the
// persisted version, so the backend — seeing a matching version — sends no
// push and the node stays on the wrong frequency (e.g. after a Fire & Rescue
// primary was chosen). Persisting the whole config keeps boot honest.
func (c *Config) AppliedConfigPath() string {
	return filepath.Join(c.DataDir, "applied-config.json")
}

// WipeCredentials clears the per-node credentials (node_token, install_id,
// enrol_code) in-memory and persists to the file this config was loaded from.
// Called when the backend tells this agent its node row has been deleted so
// the next operator-run installer gets a clean slate (fresh install_id, fresh
// enrol_code). Non-credential fields (server_url, data_dir, ...) are kept so
// the operator can still inspect them.
func (c *Config) WipeCredentials() error {
	c.NodeToken = ""
	c.InstallID = ""
	c.EnrolCode = ""
	if c.Path == "" {
		return fmt.Errorf("no path tracked on config (Load() did not run?); cannot persist wipe")
	}
	return c.Save(c.Path)
}

// Save round-trips the config back to YAML at path.
func (c *Config) Save(path string) error {
	b, err := yaml.Marshal(c)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	tmp := path + ".tmp"
	// 0o600: this file holds node_token (a bearer credential). World-readable
	// perms would let any other local user read it and impersonate the node.
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("replace config: %w", err)
	}
	return nil
}

// newUUIDv4 returns a random RFC-4122 v4 UUID string using crypto/rand.
func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}
