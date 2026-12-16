/**
 * WebSocket message protocol between node agents / staff browsers and the
 * backend hub. Text frames are JSON envelopes; binary frames are spectrum
 * data relayed verbatim (agent → hub → staff).
 *
 * Envelope: { t, id?, data? }. `id` correlates a cmd with its cmdResult.
 */
export const PROTOCOL_VERSION = 1;

export interface Envelope {
  t: string;
  id?: string;
  data?: unknown;
}

// ── agent → backend ────────────────────────────────────────────────────
export interface HelloData {
  protocolVersion?: number;
  agentVersion?: string;
  sdrtrunkVersion?: string;
  rdioVersion?: string;
  os?: string;
  arch?: string;
  hostname?: string;
  /** The agent's LAN address (the interface it would route out through).
   *  Self-reported; display only, never used for routing or auth. */
  localIp?: string;
  appliedConfigVersion?: string | null;
  // Node type the agent believes it is (radio/pager/adsb); compared to node.kind.
  kind?: string;
}

export interface StatusData {
  tuners?: unknown[];
  channels?: unknown[];
  components?: Record<string, string>;
  queueDepth?: number;
  /** Calls accepted from the local rdio that the agent could not persist. They
   *  are lost — rdio does not retry a downstream — and queueDepth stays 0 for
   *  them, so this is the only signal that a node is shedding traffic.
   *  Absent on agents older than 0.2.20. */
  uploadsDropped?: number;
  /** Calls that WERE persisted but could not be delivered within the queue's
   *  5-minute age bound and were discarded. Distinct from uploadsDropped
   *  (never persisted): this means the backend or link was down long enough to
   *  lose traffic. Absent on agents older than 0.2.21. */
  uploadsExpired?: number;
  cpuPct?: number;
  memMB?: number;
  diskFreeMB?: number;
  configVersion?: string | null;
  activeCalls?: unknown[];
  events?: unknown[];
  // Node readiness (null on older node builds).
  calibrated?: boolean | null;
  /** Automatic channel manager state + its 50-entry decision ring (radio). */
  channelManager?: unknown;
  jmbeInstalled?: boolean | null;
  // Pager nodes: the SDR's supported tuner-gain steps (dB) for the staff gain
  // dropdown. Relayed to staff verbatim.
  pagerGains?: number[];
  // ADS-B nodes: live decoder figures, read from dump1090's own stats.json
  // rather than computed by the agent.
  /** Aircraft with a position fresher than the 60s cutoff right now. */
  adsbAircraftNow?: number;
  /** Decoder messages per second over the last minute. */
  adsbMsgRate?: number;
  /** Furthest aircraft seen this decoder run, km. Only ever present when the
   *  node has an exact antenna position — dump1090 cannot compute range
   *  without --lat/--lon, which is why the pin is mandatory for this kind. */
  adsbMaxRangeKm?: number;
  /** The gain the agent's autogain loop has settled on (dB), when gain is set
   *  to "auto". Absent on fixed gain. */
  adsbGainNow?: number;
  // Poll nodes (kind 'poll'): counters since the agent started. The server
  // dispatches each poll; these only describe how the node answered.
  /** Polls fetched and returned (any HTTP status). */
  pollsOk?: number;
  /** Polls that failed in transport (timeout, DNS, TLS, body too big). */
  pollsFailed?: number;
  /** Polls the agent refused on its own checks (host, scheme, too soon). */
  pollsRefused?: number;
  /** Whether the poller is switched on (capture and feed both on). */
  pollEnabled?: boolean;
  /** The last transport error text, if any. */
  pollLastError?: string;
}

export interface EventData {
  kind: string; // callStart | crash | updateStep | configError | ...
  [k: string]: unknown;
}

// ── backend → agent ────────────────────────────────────────────────────
export interface HelloAckData {
  ok: boolean;
  configVersion?: string | null;
  updateAvailable?: boolean;
  serverProtocolVersion: number;
}

export type AgentCommandAction =
  | 'restartComponent'
  | 'rebootAgent'
  | 'update'
  | 'startChannel'
  | 'stopChannel'
  | 'tunerSet'
  | 'pushConfig'
  | 'rescanSdr'
  | 'logs'
  | 'surveySites'
  | 'surveyCancel';

/** Runtime allowlist of commands staff may forward to an agent. Even though the
 *  cmd path is owner|dev-gated, validating the action here (rather than relaying
 *  any arbitrary string) is defense-in-depth against a compromised staff token or
 *  a future lower-privilege caller. */
export const AGENT_COMMAND_ACTIONS: ReadonlySet<AgentCommandAction> = new Set([
  'restartComponent',
  'rebootAgent',
  'update',
  'startChannel',
  'stopChannel',
  'tunerSet',
  'pushConfig',
  'rescanSdr',
  'logs',
  'surveySites',
  'surveyCancel',
]);

export function isAgentCommandAction(a: unknown): a is AgentCommandAction {
  return typeof a === 'string' && AGENT_COMMAND_ACTIONS.has(a as AgentCommandAction);
}

export function parseEnvelope(raw: string): Envelope | null {
  try {
    const obj = JSON.parse(raw) as unknown;
    if (
      obj &&
      typeof obj === 'object' &&
      typeof (obj as Record<string, unknown>)['t'] === 'string'
    ) {
      return obj as Envelope;
    }
  } catch {
    /* fall through */
  }
  return null;
}

export function envelope(t: string, data?: unknown, id?: string): string {
  const e: Envelope = { t };
  if (id !== undefined) e.id = id;
  if (data !== undefined) e.data = data;
  return JSON.stringify(e);
}
