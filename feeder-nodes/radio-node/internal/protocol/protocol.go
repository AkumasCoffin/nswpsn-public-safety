// Package protocol defines the JSON WebSocket wire protocol spoken between the
// node agent and the backend. All frames are JSON text frames wrapping an
// Envelope: { "t": type, "id"?: correlation, "data"?: payload }.
package protocol

import "encoding/json"

// ProtocolVersion is the protocol revision this agent implements.
const ProtocolVersion = 1

// Outgoing message types (agent -> server).
const (
	TypeHello         = "hello"
	TypeStatus        = "status"
	TypeEvent         = "event"
	TypeConfigApplied = "configApplied"
	TypeConfigError   = "configError"
	TypeCmdResult     = "cmdResult"
	// TypeNodeDeleteAck acks a backend-initiated nodeDelete. The agent sends
	// this after it has wiped its local token + install_id (so the operator
	// re-run of the installer gets a clean slate). The backend performs the
	// actual row delete only after seeing this ack — or after the sweeper
	// timeout, when the agent wasn't around to respond.
	TypeNodeDeleteAck = "nodeDeleteAck"
)

// Incoming message types (server -> agent).
const (
	TypeHelloAck      = "helloAck"
	TypeConfigPush    = "configPush"
	TypeCmd           = "cmd"
	TypeSpectrumStart = "spectrumStart"
	TypeSpectrumStop  = "spectrumStop"
	// TypeLiveWatch tells the agent whether any staff browser is watching the
	// fleet Live view. While on, status goes out at the fast cadence so the
	// view is actually live; while off it drops back to the heartbeat rate.
	TypeLiveWatch = "liveWatch"
	TypeDisabled  = "disabled"
	// TypeNodeDelete tells the agent that staff asked for this node to be
	// removed. The agent wipes its own credentials from agent.yaml, sends a
	// nodeDeleteAck, then exits with status 66 (RestartPreventExitStatus in
	// the installer-generated systemd unit stops Restart=always from bringing
	// it back; on older units without that directive, the agent exits anyway
	// and systemd restarts into an un-enroled state that fails fast at
	// startup — still better than silent 401 backoff). Carries no data.
	TypeNodeDelete = "nodeDelete"
)

// Envelope is the outer frame for every message.
type Envelope struct {
	T    string          `json:"t"`
	ID   string          `json:"id,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

// Hello is sent immediately after the WS connects to identify the agent.
type Hello struct {
	ProtocolVersion      int    `json:"protocolVersion"`
	AgentVersion         string `json:"agentVersion"`
	SDRTrunkVersion      string `json:"sdrtrunkVersion"`
	RdioVersion          string `json:"rdioVersion"`
	OS                   string `json:"os"`
	Arch                 string `json:"arch"`
	Hostname             string `json:"hostname"`
	AppliedConfigVersion string `json:"appliedConfigVersion"`
	// Kind is the node type this agent runs as (radio/pager/adsb).
	Kind string `json:"kind"`
	// LocalIP is the machine's LAN address (display only — lets the owner
	// and staff find the box on its network). Empty when undeterminable.
	LocalIP string `json:"localIp,omitempty"`
}

// Status is the periodic heartbeat describing the agent's live state.
type Status struct {
	Tuners      []any             `json:"tuners"`
	Channels    []any             `json:"channels"`
	ActiveCalls []any             `json:"activeCalls"`
	Events      []any             `json:"events"`
	Components  map[string]string `json:"components"`
	QueueDepth  int               `json:"queueDepth"`
	// UploadsDropped: calls accepted from the local rdio that could NOT be
	// persisted to the queue (disk full, read-only data dir, fsync failure).
	// They are gone — rdio does not retry a downstream — and QueueDepth stays 0
	// for them, so without this a node shedding every call looks healthy.
	// Counts since agent start; absent on older agents.
	UploadsDropped uint64 `json:"uploadsDropped"`
	// UploadsExpired: calls that WERE persisted but could not be delivered
	// within the queue's age bound and were discarded. Distinct from
	// UploadsDropped (never persisted at all): this one means the backend or
	// the link was down long enough to lose traffic, not that the disk failed.
	UploadsExpired uint64  `json:"uploadsExpired"`
	CPUPct         float64 `json:"cpuPct"`
	MemMB          int     `json:"memMB"`
	DiskFreeMB     int     `json:"diskFreeMB"`
	ConfigVersion  *string `json:"configVersion"`
	// Node readiness reported by the SDR-Trunk control server (null on older
	// builds): CPU calibration done, and the JMBE voice codec installed.
	Calibrated    *bool `json:"calibrated"`
	JmbeInstalled *bool `json:"jmbeInstalled"`
	// ChannelManager is the automatic channel manager's state, keyed by
	// channel name (a sidecar rather than annotations on Channels, which is
	// vce's JSON forwarded verbatim). Absent on non-radio kinds and older
	// agents.
	ChannelManager any `json:"channelManager,omitempty"`
	// GPS is the position watcher's state: how many radio positions the
	// runtime has decoded and the most recent ones. Radio nodes only.
	GPS any `json:"gps,omitempty"`
	// SiteSurvey is the RF site survey's progress while one is running. A
	// survey replaces the node's channel set with test channels for minutes
	// at a time, so staff watching the node need to see that is what they are
	// looking at rather than a node that has gone strange. Absent when idle.
	SiteSurvey any `json:"siteSurvey,omitempty"`
	// LocalListen is where the owner can open this node's rdio listener page
	// on their own network (internal/localweb). Absent while that page is off
	// or not bound. The backend shows it to the node's owner only.
	LocalListen *LocalListen `json:"localListen,omitempty"`
}

// LocalListen addresses the LAN listener page. IP is the address the page is
// reachable on; Host is the machine name, for a <host>.local link.
type LocalListen struct {
	Port int    `json:"port"`
	IP   string `json:"ip,omitempty"`
	Host string `json:"host,omitempty"`
}

// HelloAck is the server's response to Hello.
type HelloAck struct {
	OK                    bool    `json:"ok"`
	ServerProtocolVersion int     `json:"serverProtocolVersion"`
	ConfigVersion         *string `json:"configVersion"`
	UpdateAvailable       bool    `json:"updateAvailable"`
}

// Command is the payload of an incoming "cmd" frame.
type Command struct {
	Action string          `json:"action"`
	Args   json.RawMessage `json:"args,omitempty"`
}

// CmdResult is the agent's reply to a command, echoing the incoming Envelope id.
type CmdResult struct {
	OK      bool   `json:"ok"`
	Message string `json:"message"`
	// Component + Lines carry a log-tail response for the "logs" command. Empty
	// for every other command (omitempty keeps normal results unchanged).
	Component string   `json:"component,omitempty"`
	Lines     []string `json:"lines,omitempty"`
}

// ConfigApplied acks a successful configPush apply.
type ConfigApplied struct {
	ConfigVersion string `json:"configVersion"`
}

// ConfigError reports a failed configPush apply and the stage that failed.
type ConfigError struct {
	Stage   string `json:"stage"`
	Message string `json:"message"`
}

// Marshal builds an Envelope with type t, optional correlation id, and a JSON
// payload built from data (which may be nil for an empty data field).
func Marshal(t string, data any, id string) ([]byte, error) {
	env := Envelope{T: t, ID: id}
	if data != nil {
		raw, err := json.Marshal(data)
		if err != nil {
			return nil, err
		}
		env.Data = raw
	}
	return json.Marshal(env)
}

// ParseEnvelope decodes a raw frame into an Envelope.
func ParseEnvelope(b []byte) (*Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(b, &env); err != nil {
		return nil, err
	}
	return &env, nil
}
