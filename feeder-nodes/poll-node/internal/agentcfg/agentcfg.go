// Package agentcfg loads, defaults, and persists the poll node agent's YAML config.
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

// Config is the full agent configuration.
type Config struct {
	ServerURL string `yaml:"server_url"`
	WSURL     string `yaml:"ws_url"`
	NodeToken string `yaml:"node_token"`
	// EnrolCode is a single-use code written by the installer on a fresh install.
	// The agent trades it for a real node token on first run (see internal/enrol)
	// and clears it. Empty on an already-enrolled agent.
	EnrolCode string `yaml:"enrol_code"`
	InstallID string `yaml:"install_id"`
	// Kind is the node type this agent runs as. Declared to the backend in
	// hello; defaults to poll (the only type this agent serves).
	Kind    string `yaml:"kind"`
	DataDir string `yaml:"data_dir"`

	// Path is where this config was loaded from — tracked so handlers that
	// need to persist back (nodeDelete wiping credentials, for example) can
	// Save without threading a path through every call site. Not serialised.
	Path string `yaml:"-"`
}

const defaultDataDir = "./data"

// Load reads and parses the YAML config at path, applies defaults, generates and
// persists an install_id if missing, derives ws_url from server_url when empty,
// and ensures the data directory exists.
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

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create dir %q: %w", cfg.DataDir, err)
	}

	if err := cfg.validateSecurity(); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// validateSecurity enforces transport-security invariants. server_url is the
// self-update integrity anchor, so a plaintext channel is refused (loopback
// excepted, for development).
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

// isLoopbackHost reports whether h is localhost or a loopback IP.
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
		c.Kind = "poll"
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

// SetNodeToken records a token issued by enrolment and clears the spent code,
// then writes the config back to disk.
func (c *Config) SetNodeToken(path, token string) error {
	c.NodeToken = token
	c.EnrolCode = ""
	return c.Save(path)
}

// AppliedConfigPath is the file recording the config last applied (version
// and the on/off switches), so the agent reports it at hello and resumes it
// on boot.
func (c *Config) AppliedConfigPath() string {
	return filepath.Join(c.DataDir, "applied-config.json")
}

// WipeCredentials clears the per-node credentials (node_token, install_id,
// enrol_code) and persists to the file this config was loaded from. Called
// when the backend says this node has been deleted.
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
	// 0o600: this file holds node_token (a bearer credential).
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
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}
