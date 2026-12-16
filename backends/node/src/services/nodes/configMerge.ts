/**
 * Build the full `configPush` payload the backend sends a node agent.
 *
 * The backend owns the BASE presets (feeder-nodes/radio-node/presets):
 *   - rdio-scanner.json — the full rdio config document (apiKeys[].key left
 *     empty; the agent fills each with a locally-generated per-system key).
 *   - default.xml       — the SDR-Trunk playlist template. The backend does
 *     NOT parse it here; the agent renders the playlist from its own bundled
 *     copy. We only read it as text so a missing/unreadable preset dir surfaces
 *     as a clear error before we try to push a half-built config.
 *
 * A node's staff-editable `config_override` (site name, control frequencies,
 * tuner gain/ppm — validated by configSchema.ts) is merged on top to produce
 * the `channelPlan`. `streamTargets` is derived from the rdio systems so the
 * agent knows which per-agency local keys to generate. `configVersion` is a
 * sha256 of the canonicalised payload (minus the version field) so the agent
 * can detect drift and re-apply only on change.
 *
 * The presets don't change at runtime, so they're parsed once and cached.
 */
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { createHash } from 'node:crypto';
import { rawLoggingActive } from './rawLogs.js';
import { config } from '../../config.js';
import { log } from '../../lib/log.js';
import type { NodeRow } from './registry.js';
import { notePollNodeState } from './pollNodes.js';
import {
  ConfigOverrideSchema,
  type ConfigOverride,
  type DecoderType,
  type DecoderConfig,
} from './configSchema.js';
import {
  getGlobalConfig,
  agenciesToSystems,
  deriveAliasesFromTalkgroups,
  type Alias,
  type GlobalConfig,
} from './globalConfig.js';

// ── payload contract ───────────────────────────────────────────────────────
export interface StreamTarget {
  systemId: number;
  name: string;
  /** The rdio apiKey for this system, set on BOTH the sdrtrunk stream and the
   *  matching rdio apiKey so a call uploads under the right systemId. Generated
   *  server-side (deterministic per systemId) — non-empty + unique so the local
   *  rdio never rejects the config on a UNIQUE(key) collision. */
  key: string;
}

/** Deterministic, stable rdio apiKey for a system. Not a secret (localhost only)
 *  — its job is to be a non-empty value unique per systemId and identical on the
 *  sdrtrunk stream and the rdio apiKey so uploads route. Stable across re-applies
 *  so the config version doesn't churn. */
function rdioKeyForSystem(systemId: number): string {
  const h = createHash('sha256').update(`nswpsn-rdio-apikey:${systemId}`).digest('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20, 32)}`;
}

/** One SDR-Trunk channel the agent renders into the playlist. */
export interface ChannelPlan {
  name: string;
  frequency: number; // Hz (control-channel freq for trunked P25) — always required
  /** Extra control frequencies for the same site, Hz. `frequency` is the
   *  primary and stays mandatory: SDR-Trunk needs one to lock onto before it
   *  can learn the rest from the transmitting site. */
  frequencies?: number[];
  decoder: DecoderType;
  system?: string;
  site?: string;
  autoStart?: boolean;
  order?: number;
  /** Device serial to pin to; omitted = any available SDR. */
  sdr?: string;
  /** Decoder-specific settings; the agent fills SDR-Trunk defaults for omitted
   *  fields when rendering this channel's <decode_configuration>. */
  decoderConfig?: DecoderConfig;
  /** Opt-out from automatic channel management; absent = managed. */
  autoManage?: boolean;
}

/** Per-SDR tuner settings, keyed by serial ("*" = apply to all SDRs). */
export interface TunerSettings {
  serial: string;
  label?: string;
  sampleRate?: number;
  gain?: number | null;
  autoGain?: boolean;
  gainParams?: Record<string, unknown>;
  ppm?: number;
  autoPpm?: boolean;
  type?: string;
}

/** One paging frequency a pager node scans, in priority order. The agent
 *  receives every frequency that fits off one SDR at once (both NSW
 *  frequencies do), so a pager node needs a single SDR. */
export interface PagerFreq {
  label: string;
  mhz: number;
}

/** Pager-node config: which frequencies + POCSAG rates to decode. The central
 *  Pagermon URL/key are NEVER here — they stay server-side (the relay forwards). */
export interface PagerConfig {
  frequencies: PagerFreq[];
  protocols: string[];
  /** Optional tuner-gain override for ALL readers: a number-as-string (dB) or
   *  "auto" (hardware AGC). Absent = the agent's built-in default gain. */
  gain?: string;
  /** Optional ppm override applied to ALL readers. Absent = the agent's
   *  per-dongle auto-measured value. */
  ppm?: number;
}

/** ADS-B node config. The decoder itself is fixed policy (device, JSON output
 *  dir, protocols) — only the tuner is adjustable, plus the antenna position
 *  the decoder needs to compute range. */
export interface AdsbConfig {
  /** Gain mode:
   *   - absent      = the decoder's own default (max gain)
   *   - "auto"      = AGENT-MANAGED adaptive gain. The agent already polls
   *                   stats.json every 5s, so it runs an autogain1090-style
   *                   loop (wiedehopf/adsb-scripts): step down while strong
   *                   messages indicate overload, step up while the receiver
   *                   is quiet, with hysteresis and a settle period. NOT the
   *                   dongle's hardware AGC, which performs badly on 1090.
   *   - "<number>"  = fixed gain in dB, autogain off.
   *  This is the recommended default for a volunteer fleet: optimal gain
   *  depends on each site's antenna, cabling and RF environment, so a single
   *  number can't be right everywhere and volunteers shouldn't have to tune. */
  gain?: string;
  /** Optional ppm correction. Absent = no correction applied. */
  ppm?: number;
  /** Exact antenna position, from the node's own lat/lon columns. dump1090 is
   *  launched with --lat/--lon and derives its max-range statistic from them,
   *  so these are functional, not informational. Hashed into configVersion, so
   *  moving the pin re-pushes and retunes the receiver live. */
  lat?: number;
  lon?: number;
}

export interface ConfigPayload {
  configVersion: string;
  channels: ChannelPlan[];
  tuners: TunerSettings[];
  /** Global SDR-Trunk aliases (synced to all nodes); agent renders them into
   *  the playlist. */
  aliases: Alias[];
  /** The full rdio-scanner.json document (apiKeys[].key empty) with global
   *  systems/groups/tags merged in. */
  rdioConfig: Record<string, unknown>;
  streamTargets: StreamTarget[];
  /** Node on/off: when false the agent stops ALL capture (radio: every SDR-Trunk
   *  channel; pager: all readers), staying connected. */
  captureEnabled: boolean;
  /** Feed on/off: when false the agent disables the downstream so it keeps
   *  running but stops uploading. */
  feedEnabled: boolean;
  /** Present only for pager nodes — the frequencies/protocols to decode. */
  pager?: PagerConfig;
  /** Present only for ADS-B nodes — tuner overrides + antenna position. */
  adsb?: AdsbConfig;
  /** Automatic channel management policy. Omitted entirely while the operator
   *  has never touched the toggle (absent = enabled on the agent), so legacy
   *  configs hash identically and don't re-apply on deploy. */
  channelManagement?: { enabled?: boolean };
  /** True while staff have a raw message capture running on this radio node:
   *  the agent then has SDR-Trunk write its decoded-message logs and uploads
   *  them. Omitted otherwise, so configs hash as before. */
  rawLogging?: boolean;
}

// Fixed pager plans (decided with the operator), one per Australian state —
// selected by the node's `state` column. Each list is sent in PRIORITY ORDER.
// The pager agent receives every frequency that fits on one SDR at once
// (internal/channelize), using another SDR only for one that does not, so the
// order only decides what keeps its place when they cannot all be received.
// There is no per-node choice: one SDR takes the whole plan. (A
// config_override.pagerPrimary left by the old staff picker is ignored.)
const PAGER_PLANS: Record<string, PagerFreq[]> = {
  NSW: [
    { label: 'NSWRFS', mhz: 148.5875 },
    { label: 'FRNSW', mhz: 148.9625 },
  ],
  // Queensland had a plan (QFES, 148.6375 MHz) until it was found to carry
  // no pages; it was removed. A state with no plan here gets the NSW one.
  // One paging system on two frequencies, carrying both Tasmania Fire Service
  // and Ambulance Tasmania. Usually only one of the two is on air in an area,
  // and which one is "main" differs by area. They are 3.5 MHz apart, wider
  // than one SDR spans, so a node with one SDR receives the first only and a
  // node with two receives both.
  TAS: [
    // ACMA lists this as 148.713, which is 148.7125 (the 12.5 kHz channel)
    // rounded to three places.
    { label: 'TASMAIN', mhz: 148.7125 },
    { label: 'TASALT', mhz: 145.175 },
  ],
};
const PAGER_PROTOCOLS = ['POCSAG512', 'POCSAG1200', 'POCSAG2400'];

// Who pages on each plan frequency, for the staff panel. Kept out of the plan
// itself: the plan is what the agent receives and what configVersion hashes,
// and a display name is no reason to re-push every node.
const PAGER_SERVICES: Record<string, string> = {
  NSWRFS: 'NSW Rural Fire Service',
  FRNSW: 'Fire & Rescue NSW',
  TASMAIN: 'Tasmania Fire Service & Ambulance Tasmania (main)',
  TASALT: 'Tasmania Fire Service & Ambulance Tasmania (alternate)',
};

/** The frequency plan for a node's state. NSW for null/unknown — every
 *  pre-097 node is a NSW deployment (the migration backfills them, but a
 *  DB-less test row or a raced read must not change a node's plan). */
export function pagerPlanFor(state?: string | null): PagerFreq[] {
  return PAGER_PLANS[(state ?? '').trim().toUpperCase()] ?? PAGER_PLANS['NSW']!;
}

/** The state's plan with who pages on each frequency, for display only. */
export function pagerPlanWithServicesFor(
  state?: string | null,
): Array<PagerFreq & { service: string | null }> {
  return pagerPlanFor(state).map((f) => ({ ...f, service: PAGER_SERVICES[f.label] ?? null }));
}

/**
 * The plan label (NSWRFS / FRNSW / TASMAIN / TASALT) for a stored page's frequency, or
 * null when it is not on the state's plan. The stored row has only freq_mhz;
 * this is what the live buffer's `source` field says for the same page.
 * Display only. The tolerance absorbs float storage, not tuning error: plan
 * frequencies are 12.5 kHz apart at the closest.
 */
export function pagerPlanLabelFor(state: string | null | undefined, mhz: number | null): string | null {
  if (mhz == null || !Number.isFinite(mhz)) return null;
  return pagerPlanFor(state).find((f) => Math.abs(f.mhz - mhz) < 0.0015)?.label ?? null;
}

/** The per-node tuner-gain override ("auto" or a number-as-string, dB), or
 *  undefined when unset (agent uses its default). Read from config_override so
 *  it persists across restarts/updates. */
export function pagerGainOf(node: NodeRow): string | undefined {
  const co = (node.config_override ?? {}) as Record<string, unknown>;
  const g = co['pagerGain'];
  if (g === 'auto') return 'auto';
  if (typeof g === 'string' && g.trim() !== '' && Number.isFinite(Number(g))) return g;
  return undefined;
}

/** The per-node ppm override, or undefined when unset (agent auto-measures). */
export function pagerPpmOf(node: NodeRow): number | undefined {
  const co = (node.config_override ?? {}) as Record<string, unknown>;
  const p = co['pagerPpm'];
  return typeof p === 'number' && Number.isFinite(p) ? p : undefined;
}

// Testing mode: staff replace a pager node's state plan with frequencies typed
// by hand, and its pages stay in the staff drawer (node-ingest never forwards
// or stores them). The agent range-checks frequencies and sanitises labels on
// its side too; these bounds are what the staff route accepts.
export const PAGER_TEST_LABEL_RE = /^[A-Za-z0-9_-]{1,16}$/;
export const PAGER_TEST_MIN_MHZ = 24;
export const PAGER_TEST_MAX_MHZ = 1766;
export const PAGER_TEST_MAX_FREQS = 8;

/** Whether a pager node is in testing mode. */
export function pagerTestingOf(node: NodeRow | null | undefined): boolean {
  const co = (node?.config_override ?? {}) as Record<string, unknown>;
  return co['pagerTesting'] === true;
}

/** The node's hand-entered test frequencies (kept while testing is off, so
 *  turning it back on restores them). Stored data is re-checked: a bad entry
 *  or a repeated label is dropped, and the list is capped. */
export function pagerTestFrequenciesOf(node: NodeRow): PagerFreq[] {
  const co = (node.config_override ?? {}) as Record<string, unknown>;
  const raw = co['pagerTestFrequencies'];
  if (!Array.isArray(raw)) return [];
  const out: PagerFreq[] = [];
  for (const f of raw) {
    if (!f || typeof f !== 'object') continue;
    const { label, mhz } = f as Record<string, unknown>;
    if (typeof label !== 'string' || !PAGER_TEST_LABEL_RE.test(label)) continue;
    if (typeof mhz !== 'number' || !Number.isFinite(mhz)) continue;
    if (mhz < PAGER_TEST_MIN_MHZ || mhz > PAGER_TEST_MAX_MHZ) continue;
    if (out.some((o) => o.label === label)) continue;
    out.push({ label, mhz });
    if (out.length >= PAGER_TEST_MAX_FREQS) break;
  }
  return out;
}

/** The frequencies a pager node receives: its test list while testing (and
 *  the list is not empty), otherwise its state's plan. */
export function pagerFrequenciesFor(node: NodeRow): PagerFreq[] {
  if (pagerTestingOf(node)) {
    const test = pagerTestFrequenciesOf(node);
    if (test.length > 0) return test;
  }
  return pagerPlanFor(node.state);
}

/** Build the lean config payload a PAGER node receives. No presets/rdio/SDR-Trunk
 *  doc, no Pagermon key — just capture/feed + the frequency plan, all hashed into
 *  configVersion so a toggle re-syncs the node. */
function buildPagerPayload(node: NodeRow): ConfigPayload {
  const pager: PagerConfig = {
    frequencies: [...pagerFrequenciesFor(node)],
    protocols: PAGER_PROTOCOLS,
  };
  // Only attach overrides when set, so nodes without them keep their previous
  // configVersion (no spurious re-push). Both are hashed in below, so changing
  // either bumps the version and re-syncs the node live.
  const gain = pagerGainOf(node);
  if (gain !== undefined) pager.gain = gain;
  const ppm = pagerPpmOf(node);
  if (ppm !== undefined) pager.ppm = ppm;
  const payloadNoVersion = {
    channels: [] as ChannelPlan[],
    tuners: [] as TunerSettings[],
    aliases: [] as Alias[],
    rdioConfig: {} as Record<string, unknown>,
    streamTargets: [] as StreamTarget[],
    captureEnabled: node.enabled,
    feedEnabled: node.feed_enabled,
    pager,
  };
  const configVersion = sha256Hex(JSON.stringify(canonicalize(payloadNoVersion)));
  return { configVersion, ...payloadNoVersion };
}

/** The per-node ADS-B gain override ("auto" or a number-as-string, dB), or
 *  undefined when unset (the decoder picks its own default). */
export function adsbGainOf(node: NodeRow): string | undefined {
  const co = (node.config_override ?? {}) as Record<string, unknown>;
  const g = co['adsbGain'];
  if (g === 'auto') return 'auto';
  if (typeof g === 'string' && g.trim() !== '' && Number.isFinite(Number(g))) return g;
  return undefined;
}

/** The per-node ADS-B ppm override, or undefined when unset. */
export function adsbPpmOf(node: NodeRow): number | undefined {
  const co = (node.config_override ?? {}) as Record<string, unknown>;
  const p = co['adsbPpm'];
  return typeof p === 'number' && Number.isFinite(p) ? p : undefined;
}

/** Build the lean config payload an ADS-B node receives. No presets, no rdio
 *  doc, no frequency plan — the decoder's whole adjustable surface is gain/ppm
 *  plus the antenna position, all hashed into configVersion so any change
 *  re-syncs the node. */
function buildAdsbPayload(node: NodeRow): ConfigPayload {
  const adsb: AdsbConfig = {};
  // Only attach values when set, so a node without overrides keeps a stable
  // configVersion (no spurious re-push on unrelated global edits).
  const gain = adsbGainOf(node);
  if (gain !== undefined) adsb.gain = gain;
  const ppm = adsbPpmOf(node);
  if (ppm !== undefined) adsb.ppm = ppm;
  if (typeof node.lat === 'number' && typeof node.lon === 'number') {
    adsb.lat = node.lat;
    adsb.lon = node.lon;
  }
  const payloadNoVersion = {
    channels: [] as ChannelPlan[],
    tuners: [] as TunerSettings[],
    aliases: [] as Alias[],
    rdioConfig: {} as Record<string, unknown>,
    streamTargets: [] as StreamTarget[],
    captureEnabled: node.enabled,
    feedEnabled: node.feed_enabled,
    adsb,
  };
  const configVersion = sha256Hex(JSON.stringify(canonicalize(payloadNoVersion)));
  return { configVersion, ...payloadNoVersion };
}

/**
 * A poll node's payload is just its two switches: it polls only while both
 * are on. Building it is also how the server learns the switches (hello and
 * every push, including staff and owner toggles), so the scheduler in
 * services/nodes/pollNodes.ts never asks a node that has been switched off.
 */
function buildPollPayload(node: NodeRow): ConfigPayload {
  notePollNodeState(node.id, node.enabled && node.feed_enabled);
  const payloadNoVersion = {
    channels: [] as ChannelPlan[],
    tuners: [] as TunerSettings[],
    aliases: [] as Alias[],
    rdioConfig: {} as Record<string, unknown>,
    streamTargets: [] as StreamTarget[],
    captureEnabled: node.enabled,
    feedEnabled: node.feed_enabled,
  };
  const configVersion = sha256Hex(JSON.stringify(canonicalize(payloadNoVersion)));
  return { configVersion, ...payloadNoVersion };
}

interface RdioSystem {
  id?: number;
  _id?: number;
  label?: string;
}

interface LoadedPresets {
  rdio: Record<string, unknown>;
  systems: RdioSystem[];
  // Kept only to fail fast if the playlist template is missing; not parsed.
  playlistXml: string;
}

let cache: LoadedPresets | null = null;

/**
 * Read + parse the base presets from NODE_PRESET_DIR, caching the result.
 * Throws if the directory or either file is missing/unreadable so callers
 * can 503 / skip rather than push a broken config.
 */
export function loadPresets(): LoadedPresets {
  if (cache) return cache;
  const dir = path.resolve(config.NODE_PRESET_DIR);
  const rdioText = readFileSync(path.join(dir, 'rdio-scanner.json'), 'utf8');
  const playlistXml = readFileSync(path.join(dir, 'default.xml'), 'utf8');
  const rdio = JSON.parse(rdioText) as Record<string, unknown>;
  const systemsRaw = rdio['systems'];
  const systems: RdioSystem[] = Array.isArray(systemsRaw)
    ? (systemsRaw as RdioSystem[])
    : [];
  cache = { rdio, systems, playlistXml };
  log.info(
    { dir, systems: systems.length },
    'loaded node config presets',
  );
  return cache;
}

/** Test/ops hook — drop the cached presets so the next build re-reads disk. */
export function _clearPresetCache(): void {
  cache = null;
}

/**
 * Canonical JSON: recursively sort object keys so the serialization is stable
 * regardless of insertion order. Arrays keep their order (order is meaningful
 * for systems/streams). Used only for hashing.
 */
function canonicalize(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalize);
  if (value && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      out[key] = canonicalize((value as Record<string, unknown>)[key]);
    }
    return out;
  }
  return value;
}

function sha256Hex(s: string): string {
  return createHash('sha256').update(s).digest('hex');
}

/**
 * Parse+validate a stored override; a malformed one degrades to empty.
 *
 * A top-level key the schema does not know is dropped and the rest is kept.
 * "Empty" means a config with no channels, which stops a live node, so a
 * stray key (one written by a newer feature, or by hand) must not cost a node
 * its channels: that happened once, with rawLoggingUntil.
 */
function parseOverride(raw: Record<string, unknown> | null | undefined): ConfigOverride {
  const parsed = ConfigOverrideSchema.safeParse(raw ?? {});
  if (parsed.success) return parsed.data;
  const unknown = new Set<string>();
  for (const issue of parsed.error.issues) {
    if (issue.code === 'unrecognized_keys' && issue.path.length === 0) {
      for (const k of issue.keys) unknown.add(k);
    }
  }
  if (unknown.size > 0) {
    const kept = Object.fromEntries(Object.entries(raw ?? {}).filter(([k]) => !unknown.has(k)));
    const again = ConfigOverrideSchema.safeParse(kept);
    if (again.success) {
      log.warn({ keys: [...unknown] }, 'node config_override has keys the schema does not know; ignoring those keys');
      return again.data;
    }
  }
  log.warn({ issues: parsed.error.issues }, 'node config_override failed schema; ignoring');
  return {};
}

/**
 * Derive the channel list. Prefers the new `channels[]`; otherwise migrates the
 * deprecated single-channel `site` form (first control frequency → one channel)
 * so pre-P5 overrides keep working.
 */
function deriveChannels(override: ConfigOverride, _node: NodeRow): ChannelPlan[] {
  // A node has exactly the channels configured on its node page — nothing is
  // synthesized. A fresh node starts with zero channels; the operator adds each
  // one (with its control frequency) manually, so no phantom/default channel is
  // ever pushed to sdrtrunk.
  if (override.channels && override.channels.length > 0) {
    return override.channels.map((c) => {
      // The node's uplink monitoring switch reaches SDR-Trunk as a setting on
      // each P25 channel. Added only when on, so a node that never used it
      // keeps the config (and version) it always had.
      if (override.uplinkMonitor === true && (c.decoder === 'p25p1' || c.decoder === 'p25p2')) {
        return { ...c, decoderConfig: { ...(c.decoderConfig ?? {}), monitorUplinks: true } };
      }
      return { ...c };
    });
  }
  return [];
}

/**
 * Derive per-SDR tuner settings. Prefers the new `tuners[]`; otherwise maps the
 * deprecated node-wide `tuner` to a single "*" (all-SDRs) entry.
 */
function deriveTuners(override: ConfigOverride): TunerSettings[] {
  if (override.tuners && override.tuners.length > 0) {
    return override.tuners.map((t) => ({ ...t }));
  }
  const legacy = override.tuner;
  if (legacy && (legacy.gain !== undefined || legacy.ppm !== undefined || legacy.type)) {
    return [{ serial: '*', gain: legacy.gain, ppm: legacy.ppm, type: legacy.type }];
  }
  return [];
}

/**
 * Merge the base presets + the global feeder config + a node's `config_override`
 * into the full ConfigPayload pushed to the agent. The global config (aliases +
 * rdio systems/groups/tags) is fetched from the DB and folded in, so editing it
 * changes every node's configVersion and re-syncs the fleet. Throws (via
 * loadPresets) if presets are unavailable.
 *
 * `global` may be passed in (e.g. when fanning out to many nodes, to fetch it
 * once); otherwise it's read here.
 */
export async function buildConfigPayload(
  node: NodeRow,
  global?: GlobalConfig,
): Promise<ConfigPayload> {
  // Pager and ADS-B nodes get lean, radio-free payloads (no presets, no rdio
  // doc). Both return BEFORE loadPresets() below, which would otherwise throw
  // on a deployment with no radio presets configured.
  if (node.kind === 'pager') return buildPagerPayload(node);
  if (node.kind === 'adsb') return buildAdsbPayload(node);
  if (node.kind === 'poll') return buildPollPayload(node);

  const presets = loadPresets();
  const globalCfg = global ?? (await getGlobalConfig());
  const override = parseOverride(node.config_override);

  const channels = deriveChannels(override, node);
  const tuners = deriveTuners(override);

  // Agencies are the single source of truth: the unified talkgroup rows drive
  // BOTH programs — each row derives its rdio talkgroup AND its SDR-Trunk alias
  // (name/group/colour/priority/route), so the two sides cannot drift.
  //
  // LEGACY SWITCH: while `sdrtrunkConfig.aliases` is still non-empty (the
  // pre-unification imported list), it is pushed verbatim exactly as before —
  // the one-off merge moves that data into the talkgroup rows and clears the
  // list, flipping the fleet to derived aliases as a property of the DATA, not
  // of what happens to be deployed. P25 channels reference a single alias list,
  // so imported aliases are collapsed into one (the list most aliases belong
  // to, else the first declared, else a default); derived aliases are all born
  // on ALIAS_LIST_NAME already.
  const sdr = globalCfg.sdrtrunkConfig ?? { aliasLists: [], aliases: [], streams: [] };
  let aliases: Alias[];
  if (sdr.aliases.length > 0) {
    const listCounts = new Map<string, number>();
    for (const a of sdr.aliases) {
      if (a.list) listCounts.set(a.list, (listCounts.get(a.list) ?? 0) + 1);
    }
    const primaryList =
      [...listCounts.entries()].sort((x, y) => y[1] - x[1])[0]?.[0] ??
      sdr.aliasLists[0]?.name ??
      'NSWPSN';
    aliases = sdr.aliases.map((a) => ({ ...a, list: primaryList }));
  } else {
    aliases = deriveAliasesFromTalkgroups(globalCfg.agencies, globalCfg.defaults ?? {});
  }
  const derivedSystems = agenciesToSystems(globalCfg.agencies);
  // systemIds of encrypted agencies — excluded from streams/apiKeys below (they
  // have no rdio side at all).
  const encryptedSystemIds = new Set(
    globalCfg.agencies.filter((a) => a.encrypted).map((a) => a.systemId),
  );

  // The rdio document: preset as the base (options/apiKeys/downstreams/etc.),
  // with the fleet-wide systems/groups/tags overlaid from the global config.
  const rdioConfig = structuredClone(presets.rdio) as Record<string, unknown>;
  if (derivedSystems.length > 0) rdioConfig['systems'] = derivedSystems;
  if (globalCfg.rdioGroups.length > 0) rdioConfig['groups'] = globalCfg.rdioGroups;
  if (globalCfg.rdioTags.length > 0) rdioConfig['tags'] = globalCfg.rdioTags;

  // Stream targets come from the IMPORTED sdrtrunk streams: each carries the
  // systemId (links a call to its rdio system + apiKey) and the name (= the
  // broadcastChannel the aliases route to). The agent mints one local key per
  // systemId and writes it onto both the stream and the matching rdio apiKey.
  // Fall back to deriving from the rdio systems only when no streams were
  // imported yet (keeps a pre-import / rdio-only config from having zero streams).
  let streamTargets: StreamTarget[];
  if (sdr.streams.length > 0) {
    streamTargets = sdr.streams.map((s) => ({
      systemId: s.systemId,
      name: s.name.trim(),
      key: rdioKeyForSystem(s.systemId),
    }));
  } else {
    const systemsForTargets = (rdioConfig['systems'] as RdioSystem[] | undefined) ?? presets.systems;
    streamTargets = systemsForTargets
      .map((s): StreamTarget | null => {
        const systemId = s.id ?? s._id;
        if (typeof systemId !== 'number') return null;
        return { systemId, name: (s.label ?? `System ${systemId}`).trim(), key: rdioKeyForSystem(systemId) };
      })
      .filter((t): t is StreamTarget => t !== null);
  }
  // De-dup stream targets by systemId (a single systemId must map to ONE rdio
  // apiKey, else the local rdio 500s on UNIQUE(key)/UNIQUE(system id)) and drop
  // encrypted agencies' systemIds — nothing ever uploads for them.
  {
    const seen = new Set<number>();
    streamTargets = streamTargets.filter(
      (t) =>
        !encryptedSystemIds.has(t.systemId) &&
        (seen.has(t.systemId) ? false : (seen.add(t.systemId), true)),
    );
  }

  // Generate one rdio apiKey per system from the SAME systems list, so a system
  // the operator creates automatically gets its own upload key (1:1). The `key`
  // is left EMPTY here — the agent fills each with the unique local key it mints
  // for that system (keys.EnsureKeys), the same key it injects into the matching
  // SDR-Trunk stream, so the two sides always agree and no key is ever set by
  // hand. This replaces the static preset apiKeys.
  if (streamTargets.length > 0) {
    rdioConfig['apiKeys'] = streamTargets.map((t, i) => ({
      _id: i + 1,
      disabled: false,
      ident: t.name,
      // Real per-system key (non-empty, unique) — the agent keeps it (it only
      // fills EMPTY keys), so the rdio apiKey and the sdrtrunk stream that
      // uploads to this systemId carry the same key.
      key: t.key,
      order: i + 1,
      systems: [{ id: t.systemId, talkgroups: '*' }],
    }));
  }

  // captureEnabled/feedEnabled are per-node and part of the hashed payload, so a
  // Node-on/off or Feed-on/off toggle changes configVersion and the agent
  // re-applies (stops/starts capture; enables/disables the rdio downstream).
  const payloadNoVersion: Omit<ConfigPayload, 'configVersion'> = {
    channels,
    tuners,
    aliases,
    rdioConfig,
    streamTargets,
    captureEnabled: node.enabled,
    feedEnabled: node.feed_enabled,
  };
  // Only when the operator has actually set it - absent must hash like before.
  if (override.channelManagement !== undefined) {
    payloadNoVersion.channelManagement = override.channelManagement;
  }
  // Timed: true only until the capture's end. Nothing re-builds this when the
  // end passes, so whoever starts a capture arranges the push that ends it
  // (api/nodes.ts), and an upload after the end triggers one too.
  if (rawLoggingActive(node)) {
    payloadNoVersion.rawLogging = true;
  }
  const configVersion = sha256Hex(JSON.stringify(canonicalize(payloadNoVersion)));

  return { configVersion, ...payloadNoVersion };
}
