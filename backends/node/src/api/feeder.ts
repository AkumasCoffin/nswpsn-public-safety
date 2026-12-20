/**
 * Volunteer-facing feeder endpoints (radio_contributor only).
 *
 * The backend generates ONE self-contained installer per OS with the caller's
 * feeder token baked in (JWT-gated). That installer downloads the agent binary
 * — and, on first run, the agent downloads its components (SDR-Trunk runtime,
 * rdio) — from static files served off the site webroot
 * (NODE_DOWNLOADS_BASE, e.g. https://ausaware.forcequit.xyz/downloads). The
 * binaries aren't secret; the token that authorizes a node lives in the
 * generated agent.yaml, which is what's protected.
 *
 *   GET /api/feeder/me                 (browser, JWT)
 *   GET /api/feeder/download/linux     (browser, JWT) → install-nswpsn-node.sh
 *   GET /api/feeder/download/windows   (browser, JWT) → install-nswpsn-node.ps1
 */
import { inAuBbox } from '../lib/auBbox.js';
import { Hono } from 'hono';
import type { MiddlewareHandler } from 'hono';
import { config } from '../config.js';
import { log } from '../lib/log.js';
import { z } from 'zod';
import { requireSupabaseJwt } from '../services/auth/supabaseJwt.js';
import { hasRole } from '../services/auth/roles.js';
import { mintNodeToken, resolveNodeToken, _clearNodeTokenCache } from '../services/auth/nodeToken.js';
import { issueEnrolCode } from '../services/auth/nodeEnrol.js';
import { adsbNodeSourceId } from '../services/nodes/adsbNodeStore.js';
import { deleteNodeCoordinated } from '../services/nodes/nodeDelete.js';
import {
  adsbNodeView,
  adsbNodeTracks,
  ADSB_TRACKS_MAX_MINUTES,
} from '../services/nodes/adsbNodeView.js';
import {
  listNodesForUser,
  createNode,
  getNode,
  rotateNodeToken,
  setNodeLocation,
  countNodesForUser,
  MAX_NODES_PER_USER,
  isNodeKind,
  autoNodeName,
  roleForKind,
  FEEDER_ROLES,
  type NodeRow,
} from '../services/nodes/registry.js';
import { getUsername } from './users.js';
import { hub } from '../services/nodes/hub.js';
import { localListenLinks } from '../services/nodes/localListen.js';
import { nodeUptime, nodeUptimeMany } from '../services/nodes/nodeUptime.js';
import { getZoneGroups, isValidZone } from '../services/nodes/rfsZones.js';
import { AU_STATES } from '../lib/stateMask.js';
import { pushConfigToNode } from '../services/nodes/configPush.js';
import { listSurveys, runningSurveys, SURVEY_PASS_PCT } from '../services/siteSurvey.js';
import { getPool } from '../db/pool.js';
import { notifyStaff } from '../services/staffNotify.js';
import { feederRadioStats, feederPagerOverview, feederPagerMessages, pagerPaging, feederNodeDecode } from './node-data.js';

export const feederRouter = new Hono();

// The URL the installed node agent connects back to (API/WebSocket).
const SERVER_URL = config.PUBLIC_BASE_URL ?? 'https://api.forcequit.xyz';

// Where the agent binary + components are served as static files (site
// webroot). The install scripts fetch the agent from here; the agent fetches
// its components (per node-versions.json) from here too.
const DOWNLOADS_BASE = config.NODE_DOWNLOADS_BASE.replace(/\/$/, '');

/** Safely embed a value inside a bash single-quoted string. */
function shSingleQuote(v: string): string {
  return `'${v.replace(/'/g, `'\\''`)}'`;
}

/** Safely embed a value inside a PowerShell single-quoted string. */
function psSingleQuote(v: string): string {
  return `'${v.replace(/'/g, `''`)}'`;
}

// The feeder API is open to ANY contributor role; the specific role a node
// KIND needs is checked per-action (see roleForKind + the create handler).
const requireContributor: MiddlewareHandler = async (c, next) => {
  const userId = c.get('userId');
  if (!userId || !(await hasRole(userId, [...FEEDER_ROLES]))) {
    return c.json({ error: 'not a feeder contributor' }, 403);
  }
  await next();
};

feederRouter.use('/api/feeder/*', requireSupabaseJwt, requireContributor);

// roleForKind lives in services/nodes/registry.ts — the ONE definition, shared
// with resolveNodeToken and the node-ws auth sweep so the three gates that
// decide whether an agent may connect can never disagree. Re-exported here
// because this module's callers have always imported it from feeder.
export { roleForKind };

/** The volunteer-facing view of one of their nodes (name/type/key-prefix +
 *  live activity). No secrets — only the token PREFIX, never the token/hash. */
function feederNodeView(n: NodeRow, surveying?: Map<string, number>) {
  const online = hub.isOnline(n.id);
  const live = hub.liveStatus(n.id);
  const st = live.status;
  const lan = online ? hub.localListenOf(n.id) : null;
  const callsLast10m = hub.uploadsInWindow(n.id);
  const isPager = n.kind === 'pager';
  const isAdsb = n.kind === 'adsb';
  const isPoll = n.kind === 'poll';
  // Poll nodes have no radio: "up" is the poller switched on, and the figures
  // are the agent's own counters since it started.
  const pst = st as (typeof st & {
    pollsOk?: number; pollsFailed?: number; pollsRefused?: number; pollLastError?: string;
  }) | null;
  const pollerUp = String(st?.components?.['poller'] ?? '').toLowerCase().includes('run');

  // Pager nodes have no SDR-Trunk channels/tuners: their "up/decoding" signal is
  // how many frequencies are being received. The agent reports one component
  // per frequency ("reader:<label>"), even when they share one SDR's reader.
  const readersUp = st?.components
    ? Object.entries(st.components).filter(
        ([k, v]) => k.startsWith('reader') && String(v).toLowerCase().includes('run'),
      ).length
    : 0;

  // ADS-B nodes run a single supervised dump1090 child: it is either decoding
  // or it isn't, so both signals come off that one component.
  const dump1090Up = String(st?.components?.['dump1090'] ?? '')
    .toLowerCase()
    .includes('run');

  const sdrUp = isPoll
    ? pollerUp
    : isPager
    ? readersUp > 0
    : isAdsb
      ? dump1090Up
      : !!(
          st &&
          (st.components?.['sdrtrunk'] ||
            (Array.isArray(st.channels) && st.channels.length > 0) ||
            (Array.isArray(st.tuners) && st.tuners.length > 0))
        );

  const decoding = isPoll
    ? online && pollerUp && (pst?.pollsOk ?? 0) > 0
    : isPager
    ? online && readersUp > 0
    : isAdsb
      // Messages, not aircraft: a receiver on a quiet night with nothing
      // overhead is still decoding perfectly well.
      ? online && dump1090Up && (st?.adsbMsgRate ?? 0) > 0
      : online &&
        sdrUp &&
        Array.isArray(st?.channels) &&
        st!.channels.some((c) => {
          const ch = c as { processing?: boolean; state?: string };
          return (
            ch.processing === true ||
            ['CONTROL', 'CALL', 'ACTIVE', 'DATA'].includes(String(ch.state ?? '').toUpperCase())
          );
        });
  // Automatic channel management: channels it has stopped read as "not
  // decoding", which to an owner looks like an unexplained Idle. Surface the
  // count so the card can say "standby (signal quality)" instead.
  const mgr = (st as { channelManager?: { channels?: Record<string, { state?: string }> } } | null)
    ?.channelManager;
  const autoStopped = mgr?.channels
    ? Object.values(mgr.channels).filter((c) => c?.state === 'autoStopped' || c?.state === 'probing').length
    : 0;

  return {
    id: n.id,
    kind: n.kind,
    installId: n.install_id,
    name: n.name,
    enabled: n.enabled,
    // An RF site survey has this node's channels stopped while it measures
    // the sites around it. Without this the owner sees a node that has simply
    // stopped decoding, which looks exactly like a fault.
    surveying: surveying?.has(n.id) ?? false,
    feedEnabled: n.feed_enabled,
    tokenPrefix: n.token_prefix,
    lat: n.lat,
    lon: n.lon,
    antennaHeightM: n.antenna_height_m,
    zone: n.zone,
    state: n.state,
    lga: n.lga,
    suburb: n.suburb,
    online,
    lastSeenAt: n.last_seen_at,
    /** Filled in by the routes that read it; a view built from a row alone
     *  cannot know it, since it comes from a separate table. */
    uptime: null as null | {
      pct: number | null; minutesUp: number; minutesWindow: number;
      currentRunMs: number | null; window: string;
    },
    agentVersion: n.agent_version,
    sdrtrunkVersion: n.sdrtrunk_version,
    rdioVersion: n.rdio_version,
    localIp: n.local_ip,
    /** This node's own listener page on the owner's network, while it is
     *  online and serving one. Owner-only: never in the staff views. */
    localListen: lan ? localListenLinks(lan) : null,
    sdrUp,
    decoding: !!decoding,
    /** Channels automatic management currently holds stopped (incl. mid-probe). */
    autoStopped,
    uploading: callsLast10m > 0,
    callsLast10m,
    // Pager alias for callsLast10m (messages relayed to Pagermon in 10 min) +
    // running-reader count, for the pager card.
    messagesLast10m: callsLast10m,
    readersUp: isPager ? readersUp : null,
    // The source label this node's aircraft carry in the merged feed, so the
    // map can offer its owner an "only my receiver" filter without
    // reconstructing the string client-side — computed by the same function
    // that stamps it onto the records, so the two cannot disagree.
    adsbSourceId: isAdsb ? adsbNodeSourceId(n.id, n.name) : null,
    // ADS-B live figures for the owner's card (null on other kinds).
    aircraftNow: isAdsb ? st?.adsbAircraftNow ?? null : null,
    msgRate: isAdsb ? st?.adsbMsgRate ?? null : null,
    maxRangeKm: isAdsb ? st?.adsbMaxRangeKm ?? null : null,
    gainNow: isAdsb ? st?.adsbGainNow ?? null : null,
    // Poll node figures (null on other kinds): requests answered, failed, and
    // declined by the agent itself, since it last started.
    pollsOk: isPoll ? pst?.pollsOk ?? null : null,
    pollsFailed: isPoll ? pst?.pollsFailed ?? null : null,
    pollsRefused: isPoll ? pst?.pollsRefused ?? null : null,
    pollLastError: isPoll ? pst?.pollLastError || null : null,
    queueDepth: typeof st?.queueDepth === 'number' ? st.queueDepth : null,
    // Calls accepted from the node's local rdio that it could not persist —
    // lost, since rdio does not retry a downstream. queueDepth stays 0 for
    // them, so without this the owner's card shows a node shedding every call
    // as perfectly healthy. Null on agents older than 0.2.20.
    uploadsDropped: typeof st?.uploadsDropped === 'number' ? st.uploadsDropped : null,
    // Persisted but never delivered inside the queue's age bound — the backend
    // or the link was down too long. Separate from uploadsDropped so a disk
    // fault and an outage are distinguishable at a glance.
    uploadsExpired: typeof st?.uploadsExpired === 'number' ? st.uploadsExpired : null,
    calibrated: st?.calibrated ?? null,
    jmbeInstalled: st?.jmbeInstalled ?? null,
    // Self-update in progress — the feeder card shows "updating" (not offline)
    // across the agent's swap/re-exec disconnect.
    updating: hub.isUpdating(n.id),
    updateStage: hub.updatingStage(n.id),
    // Pager: which frequency readers are decoding right now (RFS / FRNSW / both),
    // so the owner can see coverage on their own card.
    pagerDecoding: isPager ? hub.pagerDecoding(n.id) : null,
  };
}

// ---------------------------------------------------------------------------
// GET /api/feeder/me — the caller's nodes (no token minting).
// ---------------------------------------------------------------------------
feederRouter.get('/api/feeder/me', async (c) => {
  const userId = c.get('userId') as string;
  try {
    const rows = await listNodesForUser(userId);
    const surveying = await runningSurveys();
    const nodes = rows.map((row) => feederNodeView(row, surveying));
    // Uptime is read for every node in ONE query rather than per card: a feeder
    // with several nodes would otherwise pay a round trip each.
    const uptime = await nodeUptimeMany(rows.map((n) => n.id), '7d');
    for (const n of nodes) {
      const u = uptime.get(n.id);
      n.uptime = u
        ? { pct: u.pct, minutesUp: u.minutesUp, minutesWindow: u.minutesWindow,
            currentRunMs: u.currentRunMs, window: '7d' }
        : null;
    }
    // Which node kinds this user may create, by role — so the UI can offer only
    // what they're allowed (backend still enforces it on create).
    // One RF Node role covers every receiver kind; poll nodes have their own.
    const [rf, poll] = await Promise.all([
      hasRole(userId, [roleForKind('radio')]),
      hasRole(userId, [roleForKind('poll')]),
    ]);
    return c.json({ role: true, nodes, canCreate: { radio: rf, pager: rf, adsb: rf, poll } });
  } catch (err) {
    log.error({ err, userId }, 'Error building feeder me');
    return c.json({ error: 'Failed to load feeder info' }, 500);
  }
});

// ---------------------------------------------------------------------------
// POST /api/feeder/nodes — the contributor creates their own node (name + type).
// Mints the node's own token, returned ONCE (bake into the installer now).
// ---------------------------------------------------------------------------
const CreateNodeSchema = z
  .object({
    // Nodes are always auto-named {kind}-{user}-{uuid}. Location is REQUIRED at
    // creation, but WHAT is required differs by kind — RADIO gives the NSW RFS
    // `zone`; PAGER gives `state` (routes its Pagermon relay + frequency plan)
    // and `lga`; ADSB gives an exact lat/lon pin and nothing else. For radio and
    // pager the exact pin stays optional (PUT .../location); for adsb it is the
    // whole point: dump1090 needs --lat/--lon to compute range at all, so a
    // receiver without a precise position reports no range statistics.
    kind: z.string().refine(isNodeKind, 'invalid node kind'),
    zone: z.string().min(1).refine(isValidZone, 'unknown zone').optional(),
    state: z.enum(AU_STATES as unknown as [string, ...string[]]).optional(),
    // Free text on purpose (ABS LGA vocabulary via the UI's datalist, but ACT
    // has no LGAs and a dev DB may have no boundaries table).
    lga: z.string().trim().min(1).max(120).optional(),
    suburb: z.string().trim().max(120).optional(),
    lat: z.number().min(-90).max(90).optional(),
    lon: z.number().min(-180).max(180).optional(),
  })
  .superRefine((v, ctx) => {
    if (v.kind === 'pager' || v.kind === 'radio' || v.kind === 'poll') {
      // Radio joined the pager model (state + LGA) for the site survey;
      // zone is accepted but no longer required. A poll node's area is only
      // descriptive (it polls the whole country), but the owner's list reads
      // the same for every kind.
      if (!v.state) ctx.addIssue({ code: z.ZodIssueCode.custom, path: ['state'], message: `state required for ${v.kind} nodes` });
      if (!v.lga) ctx.addIssue({ code: z.ZodIssueCode.custom, path: ['lga'], message: `lga required for ${v.kind} nodes` });
    } else if (v.kind === 'adsb') {
      if (typeof v.lat !== 'number') ctx.addIssue({ code: z.ZodIssueCode.custom, path: ['lat'], message: 'exact antenna position (lat) required for ADS-B nodes' });
      if (typeof v.lon !== 'number') ctx.addIssue({ code: z.ZodIssueCode.custom, path: ['lon'], message: 'exact antenna position (lon) required for ADS-B nodes' });
      if (typeof v.lat === 'number' && typeof v.lon === 'number' && !inAuBbox(v.lat, v.lon)) {
        ctx.addIssue({ code: z.ZodIssueCode.custom, path: ['lat'], message: 'the antenna must be in Australia' });
      }
    }
  });
feederRouter.post('/api/feeder/nodes', async (c) => {
  const userId = c.get('userId') as string;
  try {
    const parsed = CreateNodeSchema.safeParse(await c.req.json().catch(() => ({})));
    if (!parsed.success) {
      return c.json({ error: 'invalid body', details: parsed.error.issues }, 400);
    }
    // Creating a node of a given kind is locked to that kind's contributor role:
    // radio (PSN) → radio_contributor, pager → pager_contributor.
    const needed = roleForKind(parsed.data.kind);
    if (!(await hasRole(userId, [needed]))) {
      return c.json({ error: `creating a ${parsed.data.kind} node requires the ${needed} role` }, 403);
    }
    if ((await countNodesForUser(userId)) >= MAX_NODES_PER_USER) {
      return c.json({ error: 'node limit reached' }, 429);
    }
    const name = autoNodeName(parsed.data.kind, await getUsername(userId));
    const { token, tokenHash, tokenPrefix } = mintNodeToken();
    const isPagerKind = parsed.data.kind === 'pager';
    const isAdsbKind = parsed.data.kind === 'adsb';
    const isPollKind = parsed.data.kind === 'poll';
    const node = await createNode(userId, name, parsed.data.kind, tokenHash, tokenPrefix, {
      zone: isPagerKind || isAdsbKind || isPollKind ? null : parsed.data.zone ?? null,
      state: isAdsbKind ? null : parsed.data.state ?? (isPagerKind ? null : 'NSW'),
      lga: isAdsbKind ? null : parsed.data.lga ?? null,
      suburb: isAdsbKind ? null : parsed.data.suburb ?? null,
      // ADS-B nodes are created WITH their pin (schema-enforced above) so the
      // first config push already carries --lat/--lon; the other kinds set it
      // later via PUT .../location.
      lat: isAdsbKind ? parsed.data.lat ?? null : null,
      lon: isAdsbKind ? parsed.data.lon ?? null : null,
    });
    if (!node) return c.json({ error: 'registry unavailable' }, 503);
    c.header('Cache-Control', 'no-store');
    return c.json({ node: feederNodeView(node), token });
  } catch (err) {
    log.error({ err, userId }, 'Error creating feeder node');
    return c.json({ error: 'Failed to create node' }, 500);
  }
});

// ---- Linux: one self-contained installer, token baked in --------------------
function linuxInstaller(enrolCode: string, kind: string): string {
  if (kind === 'pager') return pagerLinuxInstaller(enrolCode);
  if (kind === 'adsb') return adsbLinuxInstaller(enrolCode);
  if (kind === 'poll') return pollLinuxInstaller(enrolCode);
  const T = shSingleQuote(enrolCode);
  const S = shSingleQuote(SERVER_URL);
  const D = shSingleQuote(DOWNLOADS_BASE);
  const K = shSingleQuote(kind);
  return [
    `#!/usr/bin/env bash`,
    `# AusAware feeder node installer. Carries a single-use enrolment code.`,
    `# Run:  sudo bash install-nswpsn-node.sh    (re-run any time to update)`,
    `set -euo pipefail`,
    `ENROL_CODE=${T}`,
    `SERVER_URL=${S}`,
    `DOWNLOADS=${D}`,
    `NODE_KIND=${K}`,
    ``,
    `if [ "$(id -u)" -ne 0 ]; then exec sudo -E ENROL_CODE="$ENROL_CODE" SERVER_URL="$SERVER_URL" DOWNLOADS="$DOWNLOADS" NODE_KIND="$NODE_KIND" bash "$0" "$@"; fi`,
    `case "$(uname -m)" in`,
    `  x86_64) ARCH=amd64;;`,
    `  aarch64|arm64) ARCH=arm64;;`,
    `  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1;;`,
    `esac`,
    ``,
    `install -d /opt/nswpsn-node /etc/nswpsn-node /var/lib/nswpsn-node`,
    `id nswpsn-node >/dev/null 2>&1 || useradd -r -s /usr/sbin/nologin -G plugdev nswpsn-node || useradd -r -s /usr/sbin/nologin nswpsn-node`,
    ``,
    `# Stop any running service first: on a re-run the binary is in use, and`,
    `# writing straight to it would fail with ETXTBSY (can't truncate a running`,
    `# exe). Harmless when nothing is installed yet.`,
    `systemctl stop nswpsn-node 2>/dev/null || true`,
    `echo "Downloading node agent..."`,
    `AGENT_URL="\${DOWNLOADS%/}/nodeagent-linux-\${ARCH}"`,
    `TMP_BIN="$(mktemp)"`,
    `if command -v curl >/dev/null 2>&1; then`,
    `  curl -fsSL "$AGENT_URL" -o "$TMP_BIN"`,
    `elif command -v wget >/dev/null 2>&1; then`,
    `  wget -qO "$TMP_BIN" "$AGENT_URL"`,
    `else`,
    `  echo "error: this installer needs 'curl' or 'wget'. Install one and re-run, e.g.: sudo apt install -y curl" >&2`,
    `  exit 1`,
    `fi`,
    `[ -s "$TMP_BIN" ] || { echo "error: downloaded agent is empty (check network / URL)" >&2; exit 1; }`,
    `# Verify against the published hash when one is available, so a corrupted or`,
    `# substituted download is caught before it is ever executed.`,
    `if command -v sha256sum >/dev/null 2>&1 && command -v curl >/dev/null 2>&1; then`,
    `  WANT="$(curl -fsSL "\${AGENT_URL}.sha256" 2>/dev/null | tr -d "[:space:]" || true)"`,
    `  if [ -n "$WANT" ]; then`,
    `    GOT="$(sha256sum "$TMP_BIN" | awk "{print \\$1}")"`,
    `    if [ "$WANT" != "$GOT" ]; then`,
    `      rm -f "$TMP_BIN"`,
    `      echo "error: agent checksum mismatch (expected $WANT, got $GOT)" >&2; exit 1`,
    `    fi`,
    `  fi`,
    `fi`,
    `# install(1) unlink+creates the target, so it replaces a running exe`,
    `# atomically without ETXTBSY — the running process keeps its old inode.`,
    `install -m 0755 "$TMP_BIN" /opt/nswpsn-node/nodeagent`,
    `rm -f "$TMP_BIN"`,
    `# The service user owns its install dir so self-update can swap the binary`,
    `# in place (rename over the running exe needs write on the dir, not the file).`,
    `chown -R nswpsn-node:nswpsn-node /opt/nswpsn-node`,
    ``,
    `# Preserve an existing install_id across re-runs.`,
    `INSTALL_ID=""`,
    `if [ -f /etc/nswpsn-node/agent.yaml ]; then`,
    `  INSTALL_ID="$(sed -n 's/^install_id:[[:space:]]*"\\{0,1\\}\\([^"]*\\)"\\{0,1\\}/\\1/p' /etc/nswpsn-node/agent.yaml | head -n1)"`,
    `fi`,
    `cat > /etc/nswpsn-node/agent.yaml <<YAML`,
    `server_url: "\${SERVER_URL}"`,
    `# Empty on a fresh install: the agent trades the single-use enrolment code`,
    `# below for a real token on first run, then writes it here. Re-running the`,
    `# installer issues a NEW code, which is why downloading one no longer`,
    `# disturbs a node that is already running.`,
    `node_token: ""`,
    `enrol_code: "\${ENROL_CODE}"`,
    `install_id: "\${INSTALL_ID}"`,
    `kind: "\${NODE_KIND}"`,
    `data_dir: "/var/lib/nswpsn-node"`,
    `# SDR-Trunk + rdio are core to a feeder node and always run — the agent`,
    `# downloads + launches them from the release manifest on first run. No opt-in.`,
    `YAML`,
    `# The agent writes install_id back into agent.yaml on first run (atomic`,
    `# temp+rename), so the service user needs write on the config DIR, not just`,
    `# the file. Own the whole dir; keep the token file group-private.`,
    `chown -R nswpsn-node:nswpsn-node /etc/nswpsn-node`,
    `chmod 0750 /etc/nswpsn-node && chmod 0640 /etc/nswpsn-node/agent.yaml`,
    `chown -R nswpsn-node:nswpsn-node /var/lib/nswpsn-node`,
    ``,
    `cat > /etc/udev/rules.d/99-nswpsn-sdr.rules <<'RULES'`,
    `# RTL-SDR and common SDRs — grant plugdev access`,
    `SUBSYSTEM=="usb", ATTRS{idVendor}=="0bda", ATTRS{idProduct}=="2838", GROUP="plugdev", MODE="0660"`,
    `SUBSYSTEM=="usb", ATTRS{idVendor}=="0bda", ATTRS{idProduct}=="2832", GROUP="plugdev", MODE="0660"`,
    `SUBSYSTEM=="usb", ATTRS{idVendor}=="1d50", GROUP="plugdev", MODE="0660"`,
    `SUBSYSTEM=="usb", ATTRS{idVendor}=="03eb", GROUP="plugdev", MODE="0660"`,
    `RULES`,
    `udevadm control --reload-rules 2>/dev/null || true; udevadm trigger 2>/dev/null || true`,
    ``,
    `cat > /etc/systemd/system/nswpsn-node.service <<UNIT`,
    `[Unit]`,
    `Description=AusAware radio feeder node agent`,
    `After=network-online.target`,
    `Wants=network-online.target`,
    `[Service]`,
    `Type=simple`,
    `User=nswpsn-node`,
    `SupplementaryGroups=plugdev`,
    `ExecStart=/opt/nswpsn-node/nodeagent run --config /etc/nswpsn-node/agent.yaml`,
    `Restart=always`,
    `RestartSec=5`,
    `# Agent coordinated-delete: handleNodeDelete exits 66 after wiping its`,
    `# credentials. Without this directive Restart=always would respawn it`,
    `# straight back onto a deleted node row, locked into a backoff loop.`,
    `RestartPreventExitStatus=66`,
    `NoNewPrivileges=true`,
    `ProtectSystem=strict`,
    `# /opt/nswpsn-node must be writable so the agent can self-update its own`,
    `# binary in place (stage nodeagent.pending + swap) under ProtectSystem=strict.`,
    `ReadWritePaths=/opt/nswpsn-node /var/lib/nswpsn-node /etc/nswpsn-node`,
    `ProtectHome=true`,
    `PrivateTmp=true`,
    `[Install]`,
    `WantedBy=multi-user.target`,
    `UNIT`,
    `systemctl daemon-reload`,
    `systemctl enable --now nswpsn-node.service`,
    `echo "Done. The node is installed and starting. Check: systemctl status nswpsn-node"`,
    ``,
  ].join('\n');
}

// ---- Linux PAGER node installer (rtl_fm | multimon-ng POCSAG → Pagermon) -----
// Linux/amd64+arm64 only. Installs rtl-sdr + multimon-ng, the pager agent binary
// (served as nodeagent-pager-linux-<arch>), udev rules + the RTL kernel-module
// blacklist, and a systemd unit. A pager node needs ONE RTL dongle: the agent
// receives every frequency in the state's plan off it at once (both NSW RFS and
// Fire & Rescue NSW), leaves any spare dongle idle, and only assigns distinct
// EEPROM serials when they collide AND more than one dongle is in use.
function pagerLinuxInstaller(enrolCode: string): string {
  const T = shSingleQuote(enrolCode);
  const S = shSingleQuote(SERVER_URL);
  const D = shSingleQuote(DOWNLOADS_BASE);
  return [
    `#!/usr/bin/env bash`,
    `# AusAware PAGER feeder node installer. Carries a single-use enrolment code.`,
    `# Run:  sudo bash install-nswpsn-node.sh    (re-run any time to update)`,
    `set -euo pipefail`,
    `ENROL_CODE=${T}`,
    `SERVER_URL=${S}`,
    `DOWNLOADS=${D}`,
    `NODE_KIND='pager'`,
    ``,
    `if [ "$(id -u)" -ne 0 ]; then exec sudo -E ENROL_CODE="$ENROL_CODE" SERVER_URL="$SERVER_URL" DOWNLOADS="$DOWNLOADS" bash "$0" "$@"; fi`,
    `case "$(uname -m)" in`,
    `  x86_64) ARCH=amd64;;`,
    `  aarch64|arm64) ARCH=arm64;;`,
    `  *) echo "unsupported architecture: $(uname -m) (pager nodes are amd64/arm64)" >&2; exit 1;;`,
    `esac`,
    ``,
    `# Decode toolchain: rtl-sdr (rtl_fm, rtl_sdr, rtl_test, rtl_eeprom) + multimon-ng.`,
    `echo "Installing rtl-sdr + multimon-ng..."`,
    `if command -v apt-get >/dev/null 2>&1; then`,
    `  export DEBIAN_FRONTEND=noninteractive`,
    `  apt-get update -qq || true`,
    `  apt-get install -y --no-install-recommends rtl-sdr multimon-ng curl`,
    `else`,
    `  echo "warning: no apt-get — install 'rtl-sdr' and 'multimon-ng' manually, then re-run." >&2`,
    `fi`,
    ``,
    `install -d /opt/nswpsn-node /etc/nswpsn-node /var/lib/nswpsn-node`,
    `id nswpsn-node >/dev/null 2>&1 || useradd -r -s /usr/sbin/nologin -G plugdev nswpsn-node || useradd -r -s /usr/sbin/nologin nswpsn-node`,
    ``,
    `systemctl stop nswpsn-node 2>/dev/null || true`,
    `echo "Downloading pager node agent..."`,
    `AGENT_URL="\${DOWNLOADS%/}/nodeagent-pager-linux-\${ARCH}"`,
    `TMP_BIN="$(mktemp)"`,
    `if command -v curl >/dev/null 2>&1; then`,
    `  curl -fsSL "$AGENT_URL" -o "$TMP_BIN"`,
    `elif command -v wget >/dev/null 2>&1; then`,
    `  wget -qO "$TMP_BIN" "$AGENT_URL"`,
    `else`,
    `  echo "error: this installer needs 'curl' or 'wget'." >&2; exit 1`,
    `fi`,
    `[ -s "$TMP_BIN" ] || { echo "error: downloaded agent is empty (check network / URL)" >&2; exit 1; }`,
    `# Verify against the published hash when one is available, so a corrupted or`,
    `# substituted download is caught before it is ever executed.`,
    `if command -v sha256sum >/dev/null 2>&1 && command -v curl >/dev/null 2>&1; then`,
    `  WANT="$(curl -fsSL "\${AGENT_URL}.sha256" 2>/dev/null | tr -d "[:space:]" || true)"`,
    `  if [ -n "$WANT" ]; then`,
    `    GOT="$(sha256sum "$TMP_BIN" | awk "{print \\$1}")"`,
    `    if [ "$WANT" != "$GOT" ]; then`,
    `      rm -f "$TMP_BIN"`,
    `      echo "error: agent checksum mismatch (expected $WANT, got $GOT)" >&2; exit 1`,
    `    fi`,
    `  fi`,
    `fi`,
    `install -m 0755 "$TMP_BIN" /opt/nswpsn-node/nodeagent`,
    `rm -f "$TMP_BIN"`,
    `chown -R nswpsn-node:nswpsn-node /opt/nswpsn-node`,
    ``,
    `# Preserve an existing install_id across re-runs.`,
    `INSTALL_ID=""`,
    `if [ -f /etc/nswpsn-node/agent.yaml ]; then`,
    `  INSTALL_ID="$(sed -n 's/^install_id:[[:space:]]*"\\{0,1\\}\\([^"]*\\)"\\{0,1\\}/\\1/p' /etc/nswpsn-node/agent.yaml | head -n1)"`,
    `fi`,
    `cat > /etc/nswpsn-node/agent.yaml <<YAML`,
    `server_url: "\${SERVER_URL}"`,
    `# Empty on a fresh install: the agent trades the single-use enrolment code`,
    `# below for a real token on first run, then writes it here. Re-running the`,
    `# installer issues a NEW code, which is why downloading one no longer`,
    `# disturbs a node that is already running.`,
    `node_token: ""`,
    `enrol_code: "\${ENROL_CODE}"`,
    `install_id: "\${INSTALL_ID}"`,
    `kind: "pager"`,
    `data_dir: "/var/lib/nswpsn-node"`,
    `# Loopback relay the local readers POST decoded POCSAG lines to; the agent`,
    `# parses + relays them to the backend, which forwards to central Pagermon.`,
    `relay_addr: "127.0.0.1:17390"`,
    `# Frequencies + POCSAG rates come from the backend config push. One SDR is`,
    `# all a pager node needs: the agent receives every frequency in the plan at once.`,
    `YAML`,
    `chown -R nswpsn-node:nswpsn-node /etc/nswpsn-node`,
    `chmod 0750 /etc/nswpsn-node && chmod 0640 /etc/nswpsn-node/agent.yaml`,
    `chown -R nswpsn-node:nswpsn-node /var/lib/nswpsn-node`,
    ``,
    `# RTL-SDR USB access for the plugdev group (rtl_fm/rtl_eeprom run as the`,
    `# service user). uaccess also grants the active seat.`,
    `cat > /etc/udev/rules.d/99-nswpsn-sdr.rules <<'RULES'`,
    `SUBSYSTEM=="usb", ATTRS{idVendor}=="0bda", ATTRS{idProduct}=="2838", GROUP="plugdev", MODE="0660", TAG+="uaccess"`,
    `SUBSYSTEM=="usb", ATTRS{idVendor}=="0bda", ATTRS{idProduct}=="2832", GROUP="plugdev", MODE="0660", TAG+="uaccess"`,
    `RULES`,
    `udevadm control --reload-rules 2>/dev/null || true; udevadm trigger 2>/dev/null || true`,
    ``,
    `# The DVB-T kernel driver binds RTL dongles on sight and does not let go,`,
    `# which is what 'usb_claim_interface error -6' means. Blacklisting alone`,
    `# only helps the NEXT boot, so the running module is evicted here too.`,
    `cat > /etc/modprobe.d/blacklist-nswpsn-rtl.conf <<'BL'`,
    `blacklist dvb_usb_rtl28xxu`,
    `blacklist rtl2832`,
    `blacklist rtl2830`,
    `BL`,
    `# Leaf first: rtl2832 is what dvb_usb_rtl28xxu sits on, and removing the`,
    `# base while the leaf is loaded fails.`,
    `for m in dvb_usb_rtl28xxu rtl2832_sdr rtl2832 rtl2830; do`,
    `  modprobe -r "$m" 2>/dev/null || true`,
    `done`,
    `# modprobe -r says nothing when it fails, and the install would otherwise`,
    `# report success on a machine whose dongle can never be opened. Prove the`,
    `# SDR is reachable instead of assuming it.`,
    `SDR_OK=0`,
    `if command -v rtl_test >/dev/null 2>&1; then`,
    `  if timeout 10 rtl_test -t >/dev/null 2>&1; then SDR_OK=1; fi`,
    `fi`,
    `if [ "$SDR_OK" -ne 1 ]; then`,
    `  echo "" >&2`,
    `  echo "WARNING: the SDR could not be opened." >&2`,
    `  if lsmod 2>/dev/null | grep -q '^dvb_usb_rtl28xxu'; then`,
    `    echo "  The DVB-T driver is still loaded and holding it. It is now" >&2`,
    `    echo "  blacklisted, so a REBOOT will release the dongle:  sudo reboot" >&2`,
    `  else`,
    `    echo "  Nothing is claiming it via DVB, so check the dongle is plugged" >&2`,
    `    echo "  in and not in use by another program (rtl_test -t to retry)." >&2`,
    `  fi`,
    `  echo "  The node will install and start, but it will decode nothing until this is fixed." >&2`,
    `  echo "" >&2`,
    `fi`,
    ``,
    `cat > /etc/systemd/system/nswpsn-node.service <<UNIT`,
    `[Unit]`,
    `Description=AusAware pager feeder node agent`,
    `After=network-online.target`,
    `Wants=network-online.target`,
    `[Service]`,
    `Type=simple`,
    `User=nswpsn-node`,
    `SupplementaryGroups=plugdev`,
    `ExecStart=/opt/nswpsn-node/nodeagent run --config /etc/nswpsn-node/agent.yaml`,
    `Restart=always`,
    `RestartSec=5`,
    `# Agent coordinated-delete: handleNodeDelete exits 66 after wiping its`,
    `# credentials. Without this directive Restart=always would respawn it`,
    `# straight back onto a deleted node row, locked into a backoff loop.`,
    `RestartPreventExitStatus=66`,
    `NoNewPrivileges=true`,
    `ProtectSystem=strict`,
    `ReadWritePaths=/opt/nswpsn-node /var/lib/nswpsn-node /etc/nswpsn-node`,
    `ProtectHome=true`,
    `PrivateTmp=true`,
    `[Install]`,
    `WantedBy=multi-user.target`,
    `UNIT`,
    `systemctl daemon-reload`,
    `systemctl enable --now nswpsn-node.service`,
    `echo "Done. The pager node is installed and starting. Check: systemctl status nswpsn-node"`,
    ``,
  ].join('\n');
}

// ---- Linux ADS-B node installer (dump1090-fa -> JSON -> backend) ------------
// Linux/amd64+arm64 only. Installs dump1090-fa (FlightAware's apt repository,
// falling back to the distro's dump1090-mutability, which speaks the same
// --write-json contract), the adsb agent binary, udev rules + the RTL
// kernel-module blacklist, and a systemd unit.
//
// The decoder is NOT left to its own package service: those auto-start on
// install and would hold the dongle open before our supervised child could
// claim it. They are stopped, disabled AND masked, so a later apt upgrade
// cannot quietly resurrect one and leave the node unable to open its own SDR.
//
// Gain and antenna position are not written here - they arrive by config push,
// so staff can retune a receiver without touching the host.
export function _adsbLinuxInstaller(enrolCode: string): string {
  return adsbLinuxInstaller(enrolCode);
}

function adsbLinuxInstaller(enrolCode: string): string {
  const T = shSingleQuote(enrolCode);
  const S = shSingleQuote(SERVER_URL);
  const D = shSingleQuote(DOWNLOADS_BASE);
  return [
    `#!/usr/bin/env bash`,
    `# AusAware ADS-B feeder node installer. Carries a single-use enrolment code.`,
    `# Run:  sudo bash install-nswpsn-adsb-node.sh    (re-run any time to update)`,
    `set -euo pipefail`,
    `ENROL_CODE=${T}`,
    `SERVER_URL=${S}`,
    `DOWNLOADS=${D}`,
    ``,
    `if [ "$(id -u)" -ne 0 ]; then exec sudo -E ENROL_CODE="$ENROL_CODE" SERVER_URL="$SERVER_URL" DOWNLOADS="$DOWNLOADS" bash "$0" "$@"; fi`,
    `case "$(uname -m)" in`,
    `  x86_64) ARCH=amd64;;`,
    `  aarch64|arm64) ARCH=arm64;;`,
    `  *) echo "unsupported architecture: $(uname -m) (adsb nodes are amd64/arm64)" >&2; exit 1;;`,
    `esac`,
    ``,
    `# Decoder: dump1090-fa from FlightAware's repository, else the distro's`,
    `# dump1090-mutability. Both write the aircraft.json/stats.json the agent reads.`,
    `echo "Installing the ADS-B decoder..."`,
    `if command -v apt-get >/dev/null 2>&1; then`,
    `  export DEBIAN_FRONTEND=noninteractive`,
    `  apt-get update -qq || true`,
    `  apt-get install -y --no-install-recommends rtl-sdr curl ca-certificates || true`,
    `  if ! command -v dump1090-fa >/dev/null 2>&1; then`,
    `    # FlightAware publish ONE versioned repository package and delete the`,
    `    # previous one when they bump it, so a hardcoded version eventually`,
    `    # 404s. That failure is quiet - the install carries on and every new`,
    `    # node lands on dump1090-mutability, which writes no stats.json and so`,
    `    # reports no range. Walk down from the newest known version instead and`,
    `    # take the first that exists, which survives the next bump unattended.`,
    `    TMP_DEB="$(mktemp)"`,
    `    FA_POOL="https://www.flightaware.com/adsb/piaware/files/packages/pool/piaware/f/flightaware-apt-repository"`,
    `    FA_VER=""`,
    `    for v in 1.6 1.5 1.4 1.3; do`,
    `      if curl -fsSL "\${FA_POOL}/flightaware-apt-repository_\${v}_all.deb" -o "$TMP_DEB" 2>/dev/null; then`,
    `        FA_VER="$v"; break`,
    `      fi`,
    `    done`,
    `    if [ -n "$FA_VER" ]; then`,
    `      dpkg -i "$TMP_DEB" >/dev/null 2>&1 || true`,
    `      apt-get update -qq || true`,
    `      apt-get install -y --no-install-recommends dump1090-fa || true`,
    `    else`,
    `      echo "note: FlightAware's repository was unreachable; falling back to the distro decoder." >&2`,
    `    fi`,
    `    rm -f "$TMP_DEB"`,
    `  fi`,
    `  command -v dump1090-fa >/dev/null 2>&1 || apt-get install -y --no-install-recommends dump1090-mutability || true`,
    `else`,
    `  echo "warning: no apt-get - install rtl-sdr and dump1090-fa manually, then re-run." >&2`,
    `fi`,
    `DECODER_BIN=""`,
    `for c in dump1090-fa dump1090-mutability dump1090; do`,
    `  if command -v "$c" >/dev/null 2>&1; then DECODER_BIN="$c"; break; fi`,
    `done`,
    `if [ -z "$DECODER_BIN" ]; then`,
    `  echo "error: no dump1090 found on PATH. Install dump1090-fa and re-run." >&2; exit 1`,
    `fi`,
    `if [ "$DECODER_BIN" = "dump1090-fa" ]; then`,
    `  echo "Using decoder: $DECODER_BIN"`,
    `else`,
    `  echo "Using decoder: $DECODER_BIN (dump1090-fa unavailable - range statistics will be limited)"`,
    `fi`,
    ``,
    `# The decoder packages ship their own auto-starting service, which would`,
    `# claim the dongle before our agent can open it. Mask so an apt upgrade`,
    `# cannot quietly bring one back.`,
    `for svc in dump1090-fa dump1090-mutability dump1090; do`,
    `  systemctl stop "$svc" 2>/dev/null || true`,
    `  systemctl disable "$svc" 2>/dev/null || true`,
    `  systemctl mask "$svc" 2>/dev/null || true`,
    `done`,
    ``,
    `install -d /opt/nswpsn-node /etc/nswpsn-node /var/lib/nswpsn-node`,
    `id nswpsn-node >/dev/null 2>&1 || useradd -r -s /usr/sbin/nologin -G plugdev nswpsn-node || useradd -r -s /usr/sbin/nologin nswpsn-node`,
    ``,
    `systemctl stop nswpsn-node 2>/dev/null || true`,
    `echo "Downloading ADS-B node agent..."`,
    `AGENT_URL="\${DOWNLOADS%/}/nodeagent-adsb-linux-\${ARCH}"`,
    `TMP_BIN="$(mktemp)"`,
    `if command -v curl >/dev/null 2>&1; then`,
    `  curl -fsSL "$AGENT_URL" -o "$TMP_BIN"`,
    `elif command -v wget >/dev/null 2>&1; then`,
    `  wget -qO "$TMP_BIN" "$AGENT_URL"`,
    `else`,
    `  echo "error: this installer needs curl or wget." >&2; exit 1`,
    `fi`,
    `[ -s "$TMP_BIN" ] || { echo "error: downloaded agent is empty (check network / URL)" >&2; exit 1; }`,
    `# Verify against the published hash when one is available, so a corrupted or`,
    `# substituted download is caught before it is ever executed.`,
    `if command -v sha256sum >/dev/null 2>&1 && command -v curl >/dev/null 2>&1; then`,
    `  WANT="$(curl -fsSL "\${AGENT_URL}.sha256" 2>/dev/null | tr -d "[:space:]" || true)"`,
    `  if [ -n "$WANT" ]; then`,
    `    GOT="$(sha256sum "$TMP_BIN" | awk "{print \\$1}")"`,
    `    if [ "$WANT" != "$GOT" ]; then`,
    `      rm -f "$TMP_BIN"`,
    `      echo "error: agent checksum mismatch (expected $WANT, got $GOT)" >&2; exit 1`,
    `    fi`,
    `  fi`,
    `fi`,
    `install -m 0755 "$TMP_BIN" /opt/nswpsn-node/nodeagent`,
    `rm -f "$TMP_BIN"`,
    `chown -R nswpsn-node:nswpsn-node /opt/nswpsn-node`,
    ``,
    `# Preserve an existing install_id across re-runs. It is bound to this node on`,
    `# first connect; losing it would make the backend reject the machine.`,
    `INSTALL_ID=""`,
    `if [ -f /etc/nswpsn-node/agent.yaml ]; then`,
    `  INSTALL_ID="$(awk '/^install_id:/{print $2; exit}' /etc/nswpsn-node/agent.yaml | tr -d '"')"`,
    `fi`,
    `# Refuse anything that is not the shape the agent generates and the backend`,
    `# accepts. A malformed value is worse than none: an empty install_id makes`,
    `# the agent mint a fresh UUID and enrol normally, while a malformed one is`,
    `# sent on every connect and rejected every time.`,
    `case "$INSTALL_ID" in`,
    `  ""|*[!A-Za-z0-9._-]*) INSTALL_ID="";;`,
    `esac`,
    `cat > /etc/nswpsn-node/agent.yaml <<YAML`,
    `server_url: "\${SERVER_URL}"`,
    `# Empty on a fresh install: the agent trades the single-use enrolment code`,
    `# below for a real token on first run, then writes it here. Re-running the`,
    `# installer issues a NEW code, which is why downloading one no longer`,
    `# disturbs a node that is already running.`,
    `node_token: ""`,
    `enrol_code: "\${ENROL_CODE}"`,
    `install_id: "\${INSTALL_ID}"`,
    `kind: "adsb"`,
    `data_dir: "/var/lib/nswpsn-node"`,
    `# The decoder rewrites these files every second, so they live on tmpfs`,
    `# (systemd RuntimeDirectory) rather than wearing out an SD card.`,
    `json_dir: "/run/nswpsn-adsb"`,
    `dump1090_bin: "\${DECODER_BIN}"`,
    `# Gain and antenna position arrive by config push, not from this file.`,
    `YAML`,
    `chown -R nswpsn-node:nswpsn-node /etc/nswpsn-node`,
    `chmod 0750 /etc/nswpsn-node && chmod 0640 /etc/nswpsn-node/agent.yaml`,
    `chown -R nswpsn-node:nswpsn-node /var/lib/nswpsn-node`,
    ``,
    `# RTL-SDR USB access for the plugdev group (the decoder runs as the service`,
    `# user). uaccess also grants the active seat.`,
    `cat > /etc/udev/rules.d/99-nswpsn-sdr.rules <<'RULES'`,
    `SUBSYSTEM=="usb", ATTRS{idVendor}=="0bda", ATTRS{idProduct}=="2838", GROUP="plugdev", MODE="0660", TAG+="uaccess"`,
    `SUBSYSTEM=="usb", ATTRS{idVendor}=="0bda", ATTRS{idProduct}=="2832", GROUP="plugdev", MODE="0660", TAG+="uaccess"`,
    `RULES`,
    `udevadm control --reload-rules 2>/dev/null || true; udevadm trigger 2>/dev/null || true`,
    ``,
    `# The DVB-T kernel driver binds RTL dongles on sight and does not let go,`,
    `# which is what 'usb_claim_interface error -6' means. Blacklisting alone`,
    `# only helps the NEXT boot, so the running module is evicted here too.`,
    `cat > /etc/modprobe.d/blacklist-nswpsn-rtl.conf <<'BL'`,
    `blacklist dvb_usb_rtl28xxu`,
    `blacklist rtl2832`,
    `blacklist rtl2830`,
    `BL`,
    `# Leaf first: rtl2832 is what dvb_usb_rtl28xxu sits on, and removing the`,
    `# base while the leaf is loaded fails.`,
    `for m in dvb_usb_rtl28xxu rtl2832_sdr rtl2832 rtl2830; do`,
    `  modprobe -r "$m" 2>/dev/null || true`,
    `done`,
    `# modprobe -r says nothing when it fails, and the install would otherwise`,
    `# report success on a machine whose dongle can never be opened. Prove the`,
    `# SDR is reachable instead of assuming it.`,
    `SDR_OK=0`,
    `if command -v rtl_test >/dev/null 2>&1; then`,
    `  if timeout 10 rtl_test -t >/dev/null 2>&1; then SDR_OK=1; fi`,
    `fi`,
    `if [ "$SDR_OK" -ne 1 ]; then`,
    `  echo "" >&2`,
    `  echo "WARNING: the SDR could not be opened." >&2`,
    `  if lsmod 2>/dev/null | grep -q '^dvb_usb_rtl28xxu'; then`,
    `    echo "  The DVB-T driver is still loaded and holding it. It is now" >&2`,
    `    echo "  blacklisted, so a REBOOT will release the dongle:  sudo reboot" >&2`,
    `  else`,
    `    echo "  Nothing is claiming it via DVB, so check the dongle is plugged" >&2`,
    `    echo "  in and not in use by another program (rtl_test -t to retry)." >&2`,
    `  fi`,
    `  echo "  The node will install and start, but dump1090 will crash-loop until this is fixed." >&2`,
    `  echo "" >&2`,
    `fi`,
    ``,
    `cat > /etc/systemd/system/nswpsn-node.service <<UNIT`,
    `[Unit]`,
    `Description=AusAware ADS-B feeder node agent`,
    `After=network-online.target`,
    `Wants=network-online.target`,
    `[Service]`,
    `Type=simple`,
    `User=nswpsn-node`,
    `SupplementaryGroups=plugdev`,
    `ExecStart=/opt/nswpsn-node/nodeagent run --config /etc/nswpsn-node/agent.yaml`,
    `Restart=always`,
    `RestartSec=5`,
    `# tmpfs for the decoder's once-a-second JSON output, created and cleaned up`,
    `# by systemd and writable under ProtectSystem=strict.`,
    `RuntimeDirectory=nswpsn-adsb`,
    `RuntimeDirectoryMode=0755`,
    `NoNewPrivileges=true`,
    `ProtectSystem=strict`,
    `ReadWritePaths=/opt/nswpsn-node /var/lib/nswpsn-node /etc/nswpsn-node`,
    `ProtectHome=true`,
    `PrivateTmp=true`,
    `[Install]`,
    `WantedBy=multi-user.target`,
    `UNIT`,
    `systemctl daemon-reload`,
    `systemctl enable --now nswpsn-node.service`,
    `echo "Done. The ADS-B node is installed and starting. Check: systemctl status nswpsn-node"`,
    ``,
  ].join('\n');
}

/**
 * Poll node installer: no radio, no decoder, no USB rules. Just the agent, its
 * config and a hardened systemd unit. The agent needs nothing but outbound
 * https, so the unit is locked down further than the radio kinds'.
 */
export function _pollLinuxInstaller(enrolCode: string): string {
  return pollLinuxInstaller(enrolCode);
}

function pollLinuxInstaller(enrolCode: string): string {
  const T = shSingleQuote(enrolCode);
  const S = shSingleQuote(SERVER_URL);
  const D = shSingleQuote(DOWNLOADS_BASE);
  return [
    `#!/usr/bin/env bash`,
    `# AusAware poll node installer. Carries a single-use enrolment code.`,
    `# Run:  sudo bash install-nswpsn-poll-node.sh    (re-run any time to update)`,
    `set -euo pipefail`,
    `ENROL_CODE=${T}`,
    `SERVER_URL=${S}`,
    `DOWNLOADS=${D}`,
    ``,
    `if [ "$(id -u)" -ne 0 ]; then exec sudo -E ENROL_CODE="$ENROL_CODE" SERVER_URL="$SERVER_URL" DOWNLOADS="$DOWNLOADS" bash "$0" "$@"; fi`,
    `case "$(uname -m)" in`,
    `  x86_64) ARCH=amd64;;`,
    `  aarch64|arm64) ARCH=arm64;;`,
    `  *) echo "unsupported architecture: $(uname -m) (poll nodes are amd64/arm64)" >&2; exit 1;;`,
    `esac`,
    ``,
    `# Its own service, user and folders: the radio, pager and ADS-B agents all use`,
    `# nswpsn-node, and a poll node is often added beside one of them.`,
    `install -d /opt/nswpsn-poll-node /etc/nswpsn-poll-node /var/lib/nswpsn-poll-node`,
    `id nswpsn-poll >/dev/null 2>&1 || useradd -r -s /usr/sbin/nologin nswpsn-poll`,
    ``,
    `systemctl stop nswpsn-poll-node 2>/dev/null || true`,
    `echo "Downloading poll node agent..."`,
    `AGENT_URL="\${DOWNLOADS%/}/nodeagent-poll-linux-\${ARCH}"`,
    `TMP_BIN="$(mktemp)"`,
    `if command -v curl >/dev/null 2>&1; then`,
    `  curl -fsSL "$AGENT_URL" -o "$TMP_BIN"`,
    `elif command -v wget >/dev/null 2>&1; then`,
    `  wget -qO "$TMP_BIN" "$AGENT_URL"`,
    `else`,
    `  echo "error: this installer needs curl or wget." >&2; exit 1`,
    `fi`,
    `[ -s "$TMP_BIN" ] || { echo "error: downloaded agent is empty (check network / URL)" >&2; exit 1; }`,
    `if command -v sha256sum >/dev/null 2>&1 && command -v curl >/dev/null 2>&1; then`,
    `  WANT="$(curl -fsSL "\${AGENT_URL}.sha256" 2>/dev/null | tr -d "[:space:]" || true)"`,
    `  if [ -n "$WANT" ]; then`,
    `    GOT="$(sha256sum "$TMP_BIN" | awk "{print \\$1}")"`,
    `    if [ "$WANT" != "$GOT" ]; then`,
    `      rm -f "$TMP_BIN"`,
    `      echo "error: agent checksum mismatch (expected $WANT, got $GOT)" >&2; exit 1`,
    `    fi`,
    `  fi`,
    `fi`,
    `install -m 0755 "$TMP_BIN" /opt/nswpsn-poll-node/nodeagent`,
    `rm -f "$TMP_BIN"`,
    `chown -R nswpsn-poll:nswpsn-poll /opt/nswpsn-poll-node`,
    ``,
    `# Preserve an existing install_id across re-runs (it is bound to this node).`,
    `INSTALL_ID=""`,
    `if [ -f /etc/nswpsn-poll-node/agent.yaml ]; then`,
    `  INSTALL_ID="$(awk '/^install_id:/{print $2; exit}' /etc/nswpsn-poll-node/agent.yaml | tr -d '"')"`,
    `fi`,
    `case "$INSTALL_ID" in`,
    `  ""|*[!A-Za-z0-9._-]*) INSTALL_ID="";;`,
    `esac`,
    `cat > /etc/nswpsn-poll-node/agent.yaml <<YAML`,
    `server_url: "\${SERVER_URL}"`,
    `node_token: ""`,
    `enrol_code: "\${ENROL_CODE}"`,
    `install_id: "\${INSTALL_ID}"`,
    `kind: "poll"`,
    `data_dir: "/var/lib/nswpsn-poll-node"`,
    `YAML`,
    `chown -R nswpsn-poll:nswpsn-poll /etc/nswpsn-poll-node /var/lib/nswpsn-poll-node`,
    `chmod 0750 /etc/nswpsn-poll-node && chmod 0640 /etc/nswpsn-poll-node/agent.yaml`,
    ``,
    `cat > /etc/systemd/system/nswpsn-poll-node.service <<UNIT`,
    `[Unit]`,
    `Description=AusAware poll node agent`,
    `After=network-online.target`,
    `Wants=network-online.target`,
    `[Service]`,
    `Type=simple`,
    `User=nswpsn-poll`,
    `ExecStart=/opt/nswpsn-poll-node/nodeagent run --config /etc/nswpsn-poll-node/agent.yaml`,
    `Restart=always`,
    `RestartSec=5`,
    `RestartPreventExitStatus=66`,
    `NoNewPrivileges=true`,
    `ProtectSystem=strict`,
    `ReadWritePaths=/opt/nswpsn-poll-node /var/lib/nswpsn-poll-node /etc/nswpsn-poll-node`,
    `ProtectHome=true`,
    `PrivateTmp=true`,
    `PrivateDevices=true`,
    `ProtectKernelTunables=true`,
    `ProtectKernelModules=true`,
    `ProtectControlGroups=true`,
    `RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX`,
    `[Install]`,
    `WantedBy=multi-user.target`,
    `UNIT`,
    `systemctl daemon-reload`,
    `systemctl enable --now nswpsn-poll-node.service`,
    `echo "Done. The poll node is installed and starting. Check: systemctl status nswpsn-poll-node"`,
    ``,
  ].join('\n');
}

// ---- Windows: one self-contained PowerShell installer, token baked in -------
/** TEST-ONLY. */
export function _windowsInstaller(enrolCode: string, kind: string): string {
  return windowsInstaller(enrolCode, kind);
}

function windowsInstaller(enrolCode: string, kind: string): string {
  const T = psSingleQuote(enrolCode);
  const S = psSingleQuote(SERVER_URL);
  const D = psSingleQuote(DOWNLOADS_BASE);
  const K = psSingleQuote(kind);
  // Radio and poll nodes have Windows agents. Each kind has its own binary.
  const isPoll = kind === 'poll';
  const agentFile = isPoll ? 'nodeagent-poll-windows-amd64.exe' : 'nodeagent-windows-amd64.exe';
  // A poll node gets its own folders and service (nodeagent-poll registers
  // "nswpsn-poll-node"), so it can sit beside a radio node without replacing it.
  const folder = isPoll ? 'AusAware Poll Node' : 'NSWPSN Node';
  const svcName = isPoll ? 'nswpsn-poll-node' : 'nswpsn-node';
  return [
    isPoll
      ? `# AusAware poll node installer. A single-use enrolment code is baked`
      : `# AusAware radio feeder node installer. A single-use enrolment code is baked`,
    `# in below; the agent trades it for its own key the first time it runs.`,
    `# Right-click this file -> Run with PowerShell (it will elevate).`,
    `# Re-run any time to update.`,
    `$ErrorActionPreference = 'Stop'`,
    `$EnrolCode = ${T}`,
    `$ServerUrl = (${S}).TrimEnd('/')`,
    `$Downloads = (${D}).TrimEnd('/')`,
    `$NodeKind = ${K}`,
    ``,
    `# Elevate if not admin.`,
    `$id = [Security.Principal.WindowsIdentity]::GetCurrent()`,
    `$p = New-Object Security.Principal.WindowsPrincipal($id)`,
    `if (-not $p.IsInRole([Security.Principal.WindowsBuiltinRole]::Administrator)) {`,
    `  Start-Process powershell -Verb RunAs -ArgumentList @('-ExecutionPolicy','Bypass','-File',$PSCommandPath); exit`,
    `}`,
    ``,
    `$dir  = Join-Path $env:ProgramFiles ${psSingleQuote(folder)}`,
    `$data = Join-Path $env:ProgramData ${psSingleQuote(folder)}`,
    `New-Item -ItemType Directory -Force -Path $dir, $data | Out-Null`,
    `# ProgramData grants BUILTIN\\Users read and children inherit it, which would`,
    `# leave node_token readable by any local user once the agent enrols. Strip`,
    `# inheritance and grant only LocalSystem (the service) and Administrators,`,
    `# BEFORE agent.yaml is written. SIDs, so it works in any Windows language.`,
    `& icacls.exe $data /inheritance:r /grant:r '*S-1-5-18:(OI)(CI)F' '*S-1-5-32-544:(OI)(CI)F' /T /C /Q | Out-Null`,
    ``,
    `Write-Host 'Downloading node agent...'`,
    // The poll installer verifies the download and stops a running agent
    // before replacing it; the radio installer is left exactly as it was.
    ...(isPoll
      ? [
      `$agentUrl = "$Downloads/${agentFile}"`,
      `$agentTmp = Join-Path $env:TEMP ('nswpsn-nodeagent-' + [guid]::NewGuid() + '.exe')`,
      `Invoke-WebRequest -Uri $agentUrl -OutFile $agentTmp -UseBasicParsing`,
      `# Verify against the published hash when one is available, so a corrupted or`,
      `# substituted download is caught before it is ever run.`,
      `try { $c = (Invoke-WebRequest -Uri "$agentUrl.sha256" -UseBasicParsing).Content; if ($c -is [byte[]]) { $c = [Text.Encoding]::ASCII.GetString($c) }; $want = ([string]$c).Trim().ToLower() } catch { $want = '' }`,
      `if ($want) {`,
      `  $got = (Get-FileHash -Algorithm SHA256 -Path $agentTmp).Hash.ToLower()`,
      `  if ($want -ne $got) { Remove-Item $agentTmp -Force; throw "agent checksum mismatch (expected $want, got $got)" }`,
      `}`,
      `$svc = Get-Service -Name '${svcName}' -ErrorAction SilentlyContinue`,
      `if ($svc -and $svc.Status -eq 'Running') { Stop-Service -Name '${svcName}' -Force }`,
      `Move-Item -Force -Path $agentTmp -Destination (Join-Path $dir 'nodeagent.exe')`,
        ]
      : [`Invoke-WebRequest -Uri "$Downloads/${agentFile}" -OutFile (Join-Path $dir 'nodeagent.exe') -UseBasicParsing`]),
    ``,
    `# Preserve an existing install_id across re-runs.`,
    `$cfgPath = Join-Path $data 'agent.yaml'`,
    `$installId = ''`,
    `if (Test-Path $cfgPath) {`,
    `  $m = Select-String -Path $cfgPath -Pattern '^install_id:\\s*"?([^"]*)"?' | Select-Object -First 1`,
    `  if ($m) { $installId = $m.Matches[0].Groups[1].Value }`,
    `}`,
    `$dataFwd = $data -replace '\\\\','/'`,
    `$yaml = @"`,
    `server_url: "$ServerUrl"`,
    `node_token: ""`,
    `enrol_code: "$EnrolCode"`,
    `install_id: "$installId"`,
    `kind: "$NodeKind"`,
    `data_dir: "$dataFwd/data"`,
    `"@`,
    `Set-Content -Path $cfgPath -Value $yaml -Encoding UTF8`,
    ``,
    `& (Join-Path $dir 'nodeagent.exe') install --config $cfgPath`,
    ...(isPoll ? [`& (Join-Path $dir 'nodeagent.exe') start --config $cfgPath`] : []),
    isPoll
      ? `Write-Host 'Installed. The AusAware Poll Node service is registered and starting.'`
      : `Write-Host 'Installed. The NSWPSN Node service is registered and starting.'`,
    ``,
  ].join('\r\n');
}

/** Confirm a node belongs to the calling contributor. Returns the node or null. */
async function ownedNode(c: import('hono').Context): Promise<NodeRow | null> {
  return ownedNodeById(c, c.req.param('id'));
}

/** The same ownership check for a node id taken from the BODY rather than the
 *  path — the installer download identifies its node that way, since a node id
 *  is not a secret and passing the token no longer serves any purpose. */
async function ownedNodeById(
  c: import('hono').Context,
  id: string | undefined,
): Promise<NodeRow | null> {
  const userId = c.get('userId') as string;
  if (!id) return null;
  const node = await getNode(id);
  return node && node.user_id === userId ? node : null;
}

// ---------------------------------------------------------------------------
// POST /api/feeder/nodes/:id/rotate-token — the owner re-issues their node's
// token (e.g. to re-download the installer, since the plaintext isn't stored).
// Returns the new token ONCE; the old one stops working.
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// POST /api/feeder/nodes/:id/restart — owner self-service, ADS-B only.
//
// A full bounce, not a switch: stopping a node outright is a STAFF decision
// (the drawer's Capture toggle, which rides nodes.enabled → captureEnabled —
// the owner explicitly does not get that lever), but an owner watching their
// own receiver misbehave should not need staff to kick it. rebootAgent
// restarts BOTH the agent and its decoder: the agent exits cleanly, the
// service manager relaunches it, and the boot path kills any orphaned
// dump1090 (KillStale), re-measures ppm and starts the decoder fresh — which
// covers everything a component-only restart covers plus a wedged agent
// itself. The owner supplies nothing but the node id, which must be theirs.
// ---------------------------------------------------------------------------
feederRouter.post('/api/feeder/nodes/:id/restart', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  if (node.kind !== 'adsb') return c.json({ error: 'not an adsb node' }, 400);
  if (!hub.isOnline(node.id)) return c.json({ error: 'node is offline' }, 409);
  try {
    const result = await hub.sendCmd(node.id, 'rebootAgent', {});
    log.info({ id: node.id, ok: result.ok }, 'owner restarted adsb node agent');
    if (!result.ok) return c.json({ error: result.message || 'restart failed' }, 502);
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err, id: node.id }, 'Error restarting node');
    return c.json({ error: 'Failed to restart node' }, 500);
  }
});

feederRouter.post('/api/feeder/nodes/:id/rotate-token', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  try {
    const { token, tokenHash, tokenPrefix } = mintNodeToken();
    await rotateNodeToken(node.id, tokenHash, tokenPrefix);
    _clearNodeTokenCache();
    hub.forceDisconnectAgent(node.id, 'token rotated');
    c.header('Cache-Control', 'no-store');
    return c.json({ token });
  } catch (err) {
    log.error({ err, id: node.id }, 'Error rotating feeder node token');
    return c.json({ error: 'Failed to rotate token' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/feeder/nodes/:id/stats?window=24h|7d|30d — a LIGHT per-node summary
// (calls / receptions + top talkgroup / unit / site) so a contributor can see what their OWN radio node is hearing, without
// the staff Data page's full drill-downs. Owner-scoped (radio_contributor), NOT
// gated on any staff/team role.
// ---------------------------------------------------------------------------
/**
 * One in-flight stats build per (node, window), shared by every caller.
 *
 * The owner page polls this every 15s while a build can take longer than
 * that, so a slow build used to have a second identical build stacked on top
 * of it — two 30-second scans of the same rows, each making the other slower
 * (observed on prod: two requests a second apart, both 500ing at the
 * statement timeout). Callers that arrive mid-build now await the SAME
 * promise. Deliberately NOT a result cache: this is live data, and the entry
 * is dropped the moment the build settles.
 */
const _statsInFlight = new Map<string, Promise<unknown>>();
function feederStatsShared(
  pool: NonNullable<Awaited<ReturnType<typeof getPool>>>,
  nodeId: string,
  window: Parameters<typeof feederRadioStats>[2],
): Promise<unknown> {
  const key = `${nodeId}:${window}`;
  const running = _statsInFlight.get(key);
  if (running) return running;
  const p = feederRadioStats(pool, nodeId, window).finally(() => {
    _statsInFlight.delete(key);
  });
  _statsInFlight.set(key, p);
  return p;
}

feederRouter.get('/api/feeder/nodes/:id/stats', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  // Radio-only concepts (talkgroups/units/sites). Pager nodes have their own
  // Messages view instead.
  if (node.kind !== 'radio') return c.json({ error: 'stats are radio-only' }, 400);
  try {
    const pool = await getPool();
    if (!pool) return c.json({ error: 'database unavailable' }, 503);
    const url = new URL(c.req.url);
    const wRaw = (url.searchParams.get('window') ?? '24h').toLowerCase();
    const window = (['24h', '7d', '30d'] as const).find((w) => w === wRaw) ?? '24h';
    const stats = await feederStatsShared(pool, node.id, window);
    return c.json(stats);
  } catch (err) {
    log.error({ err, id: node.id }, 'Error building feeder node stats');
    return c.json({ error: 'Failed to load stats' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/feeder/nodes/:id/adsb?window=24h|7d|30d
// GET /api/feeder/nodes/:id/adsb-tracks?minutes=
//
// An ADS-B receiver's owner seeing their OWN receiver — live figures, daily
// history, what it recently heard, why an upload was refused, and the coverage
// picture.
//
// Same implementation as the staff routes in node-data.ts, called through the
// shared service rather than copied. That is deliberate: roleForKind lived in
// three files until a stale copy started revoking healthy pager nodes, and the
// feed-target label lived in three places until two of them told pager
// operators their pages went to rdio. One implementation, two gates.
//
// The gate here is ownership, NOT canViewNodeData — that role stays exactly as
// narrow as it is, and /api/node-data/* is not retro-fitted with node scoping.
// Those routes take any node id by design for staff, and making them
// owner-aware would mean threading ownership through a dozen siblings.
//
// Neither route can leak the antenna pin: the view emits a hasPosition boolean
// and the tracks route rounds its centre to ~1 km inside the shared service,
// with no flag to skip it.
// ---------------------------------------------------------------------------
feederRouter.get('/api/feeder/nodes/:id/adsb', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  // Mirrors the radio-only guard on /stats: the payloads share nothing, so a
  // radio node asking here is a caller bug, not an empty result.
  if (node.kind !== 'adsb') return c.json({ error: 'not an adsb node' }, 400);
  try {
    const url = new URL(c.req.url);
    const wRaw = (url.searchParams.get('window') ?? '24h').toLowerCase();
    const window = (['24h', '7d', '30d'] as const).find((w) => w === wRaw) ?? '24h';
    const view = await adsbNodeView(node.id, window);
    if (!view) return c.json({ error: 'database unavailable' }, 503);
    return c.json(view);
  } catch (err) {
    log.error({ err, id: node.id }, 'Error building feeder adsb view');
    return c.json({ error: 'Failed to load receiver' }, 500);
  }
});

// Uptime for one of the caller's own nodes, with its hour-by-hour series.
// Every kind, not just ADS-B: the presence record is the WS heartbeat, which
// radio and pager send too.
feederRouter.get('/api/feeder/nodes/:id/uptime', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  try {
    const url = new URL(c.req.url);
    const window = (url.searchParams.get('window') ?? '7d').trim();
    const u = await nodeUptime(node.id, window);
    if (!u) return c.json({ error: 'database unavailable' }, 503);
    return c.json({ window, ...u });
  } catch (err) {
    log.error({ err, id: node.id }, 'Error building feeder uptime');
    return c.json({ error: 'Failed to load uptime' }, 500);
  }
});

feederRouter.get('/api/feeder/nodes/:id/adsb-tracks', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  if (node.kind !== 'adsb') return c.json({ error: 'not an adsb node' }, 400);
  try {
    const url = new URL(c.req.url);
    const minutes = Number(url.searchParams.get('minutes') ?? ADSB_TRACKS_MAX_MINUTES);
    return c.json(await adsbNodeTracks(node.id, minutes));
  } catch (err) {
    log.error({ err, id: node.id }, 'Error building feeder adsb tracks');
    return c.json({ error: 'Failed to load coverage' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/feeder/zones — the RFS zone list (grouped by Area Command) that backs
// the location picker's required zone dropdown. Reference data; any logged-in
// user (feeder or staff) may read it.
// ---------------------------------------------------------------------------
feederRouter.get('/api/feeder/zones', (c) => {
  c.header('Cache-Control', 'public, max-age=3600');
  return c.json({ groups: getZoneGroups() });
});

// ---------------------------------------------------------------------------
// PUT /api/feeder/nodes/:id/location — set the node's location: its REQUIRED
// coarse area (RFS `zone` for radio nodes; `state` + `lga` for pager nodes)
// plus the OPTIONAL exact antenna pin (lat/lon for coverage + channel tuning).
// Pass null lat/lon for "area only".
//
// ADS-B is the exception: the pin IS the location and is mandatory. It is not
// decoration — dump1090 is launched with --lat/--lon and computes its range
// statistics from them, so an approximate position produces wrong numbers and
// a missing one produces none at all.
// ---------------------------------------------------------------------------
// Radio nodes adopted the pager location model (state + LGA) when the site
// survey arrived — candidate GRN sites are selected by LGA adjacency. The RFS
// `zone` is retired from this form; the column survives for old rows and
// displays fall back zone ?? lga.
const RadioLocationSchema = z.object({
  state: z.enum(AU_STATES as unknown as [string, ...string[]]),
  lga: z.string().trim().min(1).max(120),
  suburb: z.string().trim().max(120).optional(),
  lat: z.number().min(-90).max(90).nullable(),
  lon: z.number().min(-180).max(180).nullable(),
});
const PagerLocationSchema = z.object({
  state: z.enum(AU_STATES as unknown as [string, ...string[]]),
  lga: z.string().trim().min(1).max(120),
  lat: z.number().min(-90).max(90).nullable(),
  lon: z.number().min(-180).max(180).nullable(),
});
// Not nullable: an ADS-B node cannot go "area only".
// The pin bounds what the node may report (aircraft over 800 km from it are
// dropped), so a pin outside Australia would let a node feed the map from
// anywhere.
const AdsbLocationSchema = z.object({
  lat: z.number().min(-90).max(90),
  lon: z.number().min(-180).max(180),
  // Antenna height above the ground, metres. Optional: absent leaves it as it
  // was, null clears it back to the assumed default.
  antennaHeightM: z.number().min(0).max(500).nullable().optional(),
}).refine((v) => inAuBbox(v.lat, v.lon), { message: 'the antenna must be in Australia', path: ['lat'] });
feederRouter.put('/api/feeder/nodes/:id/location', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  const body = await c.req.json().catch(() => ({}));
  const parsed =
    node.kind === 'pager'
      ? PagerLocationSchema.safeParse(body)
      : node.kind === 'adsb'
        ? AdsbLocationSchema.safeParse(body)
        : RadioLocationSchema.safeParse(body);
  if (!parsed.success) {
    return c.json(
      {
        error:
          node.kind === 'adsb'
            ? 'an exact antenna position (lat/lon) is required for ADS-B nodes'
            : 'invalid location',
        details: parsed.error.issues,
      },
      400,
    );
  }
  try {
    const updated = await setNodeLocation(node.id, {
      ...parsed.data,
      // Radio saves write suburb (possibly clearing it); other kinds leave it.
      ...(node.kind === 'radio' ? { suburb: (parsed.data as { suburb?: string }).suburb ?? null } : {}),
    });
    // A pager node's state picks which state's Pagermon its pages are
    // forwarded to and which frequency plan it is tuned to. The owner may
    // change it (they move house, they mis-picked it), but staff should know:
    // the change silently re-routes that node's pages.
    const newState = (parsed.data as { state?: string }).state;
    if (node.kind === 'pager' && newState && newState !== node.state) {
      log.info({ id: node.id, from: node.state, to: newState }, 'owner changed pager node state');
      notifyStaff(await getPool(), {
        kind: 'new_node',
        event: 'update',
        ref: String(node.id),
        title: 'pager node state changed',
        subtitle: `${node.state ?? 'unset'} \u2192 ${newState}`,
        fields: [
          { name: 'Name', value: node.name },
          { name: 'From', value: node.state ?? 'unset' },
          { name: 'To', value: newState },
        ],
      });
    }
    // A pager node's state selects its frequency plan, and an ADS-B node's
    // lat/lon become the decoder's --lat/--lon — re-push so either change
    // retunes the node live (no-op when offline or unchanged).
    if (node.kind !== 'radio') await pushConfigToNode(node.id).catch(() => {});
    return c.json({ node: updated ? feederNodeView(updated) : null });
  } catch (err) {
    log.error({ err, id: node.id }, 'Error setting node location');
    return c.json({ error: 'Failed to set location' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/feeder/nodes/:id/decode?range=24h|7d — the owner's decode-health
// chart: one series per site the node decodes, so they can see their node is
// healthy (and which site is not). Radio only; samples are kept 7 days.
// ---------------------------------------------------------------------------
feederRouter.get('/api/feeder/nodes/:id/decode', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  if (node.kind !== 'radio') return c.json({ error: 'decode history is radio-only' }, 400);
  try {
    const pool = await getPool();
    if (!pool) return c.json({ error: 'database unavailable' }, 503);
    const range = (new URL(c.req.url).searchParams.get('range') ?? '24h').toLowerCase();
    c.header('Cache-Control', 'no-store');
    return c.json(await feederNodeDecode(pool, node.id, range));
  } catch (err) {
    log.error({ err, id: node.id }, 'Error building feeder decode history');
    return c.json({ error: 'Failed to load decode history' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/feeder/nodes/:id/site-surveys — the owner's read-only view of their
// radio node's survey history (the trigger stays staff-side).
// ---------------------------------------------------------------------------
feederRouter.get('/api/feeder/nodes/:id/site-surveys', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  if (node.kind !== 'radio') return c.json({ error: 'surveys are radio-only' }, 400);
  try {
    return c.json({ surveys: await listSurveys(node.id), passPct: SURVEY_PASS_PCT });
  } catch (err) {
    log.error({ err, id: node.id }, 'Error fetching surveys (owner)');
    return c.json({ error: 'Failed to fetch surveys' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/feeder/nodes/:id/pager-overview
// GET /api/feeder/nodes/:id/pager-messages?window=24h|7d|30d&filtered=0|1&limit=50&offset=0
//
// The owner's view of their own pager node, from the stored pages: an overview
// (24 hours and 7 days), and the node's messages with traffic and filtered
// apart. Same implementation as the staff pager views in node-data.ts, so the
// two never disagree about what was filtered. Gated on ownership, like /stats
// and /adsb; a node of another kind is a caller bug, not an empty result.
//
// These replace /messages, which read the in-memory ring buffer: 50 decodes,
// nine in ten of them filtered, gone on every restart.
// ---------------------------------------------------------------------------
feederRouter.get('/api/feeder/nodes/:id/pager-overview', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  if (node.kind !== 'pager') return c.json({ error: 'not a pager node' }, 400);
  try {
    const pool = await getPool();
    if (!pool) return c.json({ error: 'database unavailable' }, 503);
    c.header('Cache-Control', 'no-store');
    return c.json(await feederPagerOverview(pool, node.id));
  } catch (err) {
    log.error({ err, id: node.id }, 'Error building feeder pager overview');
    return c.json({ error: 'Failed to load overview' }, 500);
  }
});

feederRouter.get('/api/feeder/nodes/:id/pager-messages', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  if (node.kind !== 'pager') return c.json({ error: 'not a pager node' }, 400);
  try {
    const pool = await getPool();
    if (!pool) return c.json({ error: 'database unavailable' }, 503);
    const url = new URL(c.req.url);
    const wRaw = (url.searchParams.get('window') ?? '24h').toLowerCase();
    const window = (['24h', '7d', '30d'] as const).find((w) => w === wRaw) ?? '24h';
    const filtered = url.searchParams.get('filtered') === '1';
    const { limit, offset } = pagerPaging(url);
    c.header('Cache-Control', 'no-store');
    return c.json(await feederPagerMessages(pool, node, { window, filtered, limit, offset }));
  } catch (err) {
    log.error({ err, id: node.id }, 'Error listing feeder pager messages');
    return c.json({ error: 'Failed to load messages' }, 500);
  }
});

// ---------------------------------------------------------------------------
// DELETE /api/feeder/nodes/:id — the owner removes (hard-revokes) their node.
// ---------------------------------------------------------------------------
feederRouter.delete('/api/feeder/nodes/:id', async (c) => {
  const node = await ownedNode(c);
  if (!node) return c.json({ error: 'not your node' }, 404);
  try {
    // The same coordinated delete staff use (services/nodes/nodeDelete.ts):
    // an online agent wipes its own credentials and exits before the row
    // goes, instead of being left holding a dead token. Its finalise clears
    // the hub, call window, ADS-B state, node clock, token cache and raw logs.
    const result = await deleteNodeCoordinated(node.id);
    if (result === 'pending') {
      return c.json({ ok: true, pending: true, reason: 'awaiting agent ack' }, 202);
    }
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err, id: node.id }, 'Error deleting feeder node');
    return c.json({ error: 'Failed to delete node' }, 500);
  }
});

// Installer download is POST with the NODE ID in the body (never a URL/query,
// so nothing leaks via logs or referrer).
//
// It used to take the node's plaintext token, because the token was baked into
// the script. The token is hashed at rest and never re-derivable, so the page
// could only supply one it still held in memory — and after a reload it had to
// MINT A NEW ONE, silently killing whatever agent was already running on that
// node. The downloaded file was also a permanent credential sitting in a
// volunteer's home directory.
//
// Now the script carries a single-use enrolment code instead, and the node's
// token is untouched by downloading. A running node keeps running; the change
// of credential happens when an installer is RUN, which is what the operator
// actually meant.
const DownloadSchema = z.object({ nodeId: z.string().min(1) });

async function serveInstaller(c: import('hono').Context, os: 'linux' | 'windows') {
  const parsed = DownloadSchema.safeParse(await c.req.json().catch(() => ({})));
  if (!parsed.success) return c.json({ error: 'nodeId required' }, 400);
  // ownedNodeById does the JWT-user ownership check, so a node id — which is
  // not a secret — is all the caller needs to supply.
  const node = await ownedNodeById(c, parsed.data.nodeId);
  if (!node) return c.json({ error: 'not your node' }, 404);
  // Radio and poll nodes have a Windows agent. Pager (rtl_fm | multimon-ng)
  // and ADS-B (dump1090 + a bash launcher) are both Linux-only stacks, so this
  // gate is stated as an allowlist — a future kind is Linux-only by default
  // rather than silently handed a PowerShell script that cannot work.
  if (node.kind !== 'radio' && node.kind !== 'poll' && os === 'windows') {
    return c.json({ error: node.kind + ' nodes are Linux only' }, 400);
  }
  const code = await issueEnrolCode(node.id);
  if (!code) return c.json({ error: 'could not issue an enrolment code' }, 503);

  const body = os === 'linux' ? linuxInstaller(code, node.kind) : windowsInstaller(code, node.kind);
  const ext = os === 'linux' ? 'sh' : 'ps1';
  return c.body(body, 200, {
    'Content-Type': os === 'linux' ? 'text/x-shellscript' : 'text/plain; charset=utf-8',
    // Name the file by node kind so a radio vs pager installer is identifiable.
    'Content-Disposition': `attachment; filename="install-nswpsn-${node.kind}-node.${ext}"`,
    'Access-Control-Expose-Headers': 'Content-Disposition',
    'Cache-Control': 'no-store',
  });
}

feederRouter.post('/api/feeder/download/linux', async (c) => {
  try {
    return await serveInstaller(c, 'linux');
  } catch (err) {
    log.error({ err }, 'Error building linux installer');
    return c.json({ error: 'Failed to build installer' }, 500);
  }
});

feederRouter.post('/api/feeder/download/windows', async (c) => {
  try {
    return await serveInstaller(c, 'windows');
  } catch (err) {
    log.error({ err }, 'Error building windows installer');
    return c.json({ error: 'Failed to build installer' }, 500);
  }
});
