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
	// TypePollResult answers one TypePoll, echoing its envelope id.
	TypePollResult = "pollResult"
)

// Incoming message types (server -> agent).
const (
	TypeHelloAck      = "helloAck"
	TypeConfigPush    = "configPush"
	TypeCmd           = "cmd"
	TypeSpectrumStart = "spectrumStart"
	TypeSpectrumStop  = "spectrumStop"
	TypeDisabled      = "disabled"
	// TypeNodeDelete tells the agent that staff asked for this node to be
	// removed. The agent wipes its own credentials from agent.yaml, sends a
	// nodeDeleteAck, then exits with status 66 (RestartPreventExitStatus in
	// the installer-generated systemd unit stops Restart=always from bringing
	// it back; on older units without that directive, the agent exits anyway
	// and systemd restarts into an un-enroled state that fails fast at
	// startup — still better than silent 401 backoff). Carries no data.
	TypeNodeDelete = "nodeDelete"
	// TypePoll asks the agent to make ONE request, now, and send back what it
	// got. The backend decides what is asked for and when; the agent never
	// polls on its own and never retries.
	TypePoll = "poll"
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
	// Kind is the node type this agent runs as (always "poll" for this agent).
	Kind string `json:"kind"`
	// LocalIP is the machine's LAN address (display only — lets the owner
	// and staff find the box on its network). Empty when undeterminable.
	LocalIP string `json:"localIp,omitempty"`
}

// Status is the periodic heartbeat describing the agent's live state.
type Status struct {
	Tuners        []any             `json:"tuners"`
	Channels      []any             `json:"channels"`
	ActiveCalls   []any             `json:"activeCalls"`
	Events        []any             `json:"events"`
	Components    map[string]string `json:"components"`
	QueueDepth    int               `json:"queueDepth"`
	CPUPct        float64           `json:"cpuPct"`
	MemMB         int               `json:"memMB"`
	DiskFreeMB    int               `json:"diskFreeMB"`
	ConfigVersion *string           `json:"configVersion"`
	// Poll figures since the agent started.
	PollsOK     uint64 `json:"pollsOk"`
	PollsFailed uint64 `json:"pollsFailed"`
	// PollsRefused counts requests the agent declined itself: a host not on
	// its allowlist, asked again too soon, or while switched off.
	PollsRefused uint64 `json:"pollsRefused"`
	// PollEnabled is whether the node is currently accepting poll requests
	// (the backend's capture and feed switches).
	PollEnabled bool `json:"pollEnabled"`
	// PollLastError is the last failure, for the owner's page. Empty when the
	// last poll worked.
	PollLastError string `json:"pollLastError,omitempty"`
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

// PollRequest is the payload of an incoming "poll" frame.
type PollRequest struct {
	// URL to GET. Must be https and on the agent's own host allowlist.
	URL string `json:"url"`
	// TimeoutMs bounds the whole request. Clamped by the agent.
	TimeoutMs int `json:"timeoutMs"`
}

// PollResult is the agent's answer to one PollRequest. The body is returned
// verbatim for the backend to parse: the agent does not interpret it.
type PollResult struct {
	// Status is the upstream HTTP status, 0 when no response was received.
	Status int `json:"status"`
	// Body is the response body (empty on failure or a refused request).
	Body string `json:"body,omitempty"`
	// RetryAfter and RateLimitReset are those response headers, verbatim, so
	// the backend can rest this node the way the upstream asked.
	RetryAfter     string `json:"retryAfter,omitempty"`
	RateLimitReset string `json:"rateLimitReset,omitempty"`
	// FetchMs is how long the request took.
	FetchMs int64 `json:"fetchMs"`
	// Error describes a failure that produced no usable response, or why the
	// agent refused to make the request.
	Error string `json:"error,omitempty"`
	// Refused is true when the agent declined to make the request at all.
	Refused bool `json:"refused,omitempty"`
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
