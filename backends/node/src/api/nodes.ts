/**
 * Staff feeder-node management.
 *
 * The DB-persisted node registry (registry.ts) plus live/ephemeral status
 * from the in-memory hub (hub.ts) merged on top. Read/write split:
 *   - GET reads (list/detail/config/stats/global-config/auto-update) are gated
 *     with requireRole(canViewNodeData) — owner|dev|node_monitor (view-only).
 *   - Every mutating route stays requireRole(canManageNodes) — owner|dev only;
 *     DELETE /:id is owner-only (isOwner).
 * The public NSWPSN_API_KEY alone can't reach any of these — only a logged-in
 * user with the right role can.
 *
 *   GET    /api/nodes
 *   GET    /api/nodes/:id
 *   PATCH  /api/nodes/:id
 *   POST   /api/nodes/:id/cmd
 *   GET    /api/nodes/:id/config
 *   GET    /api/nodes/:id/stats
 *   POST   /api/nodes/users/:userId/rotate-feeder-token
 *   DELETE /api/nodes/:id
 */
import { Hono } from 'hono';
import { z } from 'zod';
import { createHash } from 'node:crypto';
import { log } from '../lib/log.js';
import { requireRole, canManageNodes, canViewNodeData, isOwner } from '../services/auth/roles.js';
import {
  listNodes,
  getNode,
  createNode,
  rotateNodeToken,
  setPagerTuning,
  setPagerTesting,
  setAdsbTuning,
  setNodeLocation,
  countNodesForUser,
  MAX_NODES_PER_USER,
  isNodeKind,
  autoNodeName,
  updateNode,
  deleteNode,
  getNodeStats,
  setRawLoggingUntil,
  type NodeRow,
  type NodePatch,
} from '../services/nodes/registry.js';
import { hub } from '../services/nodes/hub.js';
import { listChanMgrLog } from '../services/nodes/chanmgrLog.js';
import { handleSurveyCommand, listSurveys, runningSurveys, SURVEY_PASS_PCT } from '../services/siteSurvey.js';
import { allTaggedSites, lgaRingDepths } from '../services/grnCandidates.js';
import { nodeUptimeMany } from '../services/nodes/nodeUptime.js';
import { liveCallWindow } from '../services/nodeCallWindow.js';
import { isAgentCommandAction } from '../services/nodes/protocol.js';
import { getUsernameMap, getUsername } from './users.js';
import { ConfigOverrideSchema } from '../services/nodes/configSchema.js';
import {
  buildConfigPayload,
  pagerGainOf,
  pagerPpmOf,
  pagerPlanWithServicesFor,
  pagerTestingOf,
  pagerTestFrequenciesOf,
  PAGER_TEST_LABEL_RE,
  PAGER_TEST_MIN_MHZ,
  PAGER_TEST_MAX_MHZ,
  PAGER_TEST_MAX_FREQS,
  adsbGainOf,
  adsbPpmOf,
} from '../services/nodes/configMerge.js';
import { createReadStream } from 'node:fs';
import { stat } from 'node:fs/promises';
import { Readable } from 'node:stream';
import { AU_STATES } from '../lib/stateMask.js';
import {
  clearRawLogs,
  listRawLogs,
  rawLogPath,
  rawLoggingActive,
  rawLoggingUntilOf,
  RAW_LOG_DEFAULT_MINUTES,
  RAW_LOG_MAX_MINUTES,
} from '../services/nodes/rawLogs.js';
import { isValidZone } from '../services/nodes/rfsZones.js';
import { pushConfigToNode, pushConfigToAllNodes } from '../services/nodes/configPush.js';
import {
  getGlobalConfig,
  saveGlobalConfig,
  GlobalConfigPatchSchema,
  getAutoUpdate,
  setAutoUpdate,
} from '../services/nodes/globalConfig.js';
import { clearAdsbNodeState } from '../services/nodes/adsbNodeStore.js';
import { _resetNodeClock } from '../sources/adsb.js';
import { mintNodeToken, _clearNodeTokenCache } from '../services/auth/nodeToken.js';
import { finaliseNodeDelete, markNodeDeletePending } from '../services/nodes/nodeDelete.js';

export const nodesRouter = new Hono();

/**
 * A fingerprint of the STORED config_override, for compare-and-set on PATCH.
 *
 * Not `nodes.config_version`: that is the version the AGENT last reported
 * applying, it is null until a node has connected, and it lags a push — so it
 * says nothing about whether the row a client edited is still the row in the
 * table. This does.
 *
 * Plain JSON.stringify is enough, with no canonical key ordering, because both
 * sides of every comparison are computed this way from the same jsonb column,
 * and Postgres normalises jsonb key order on storage. It is never compared
 * against a hash anybody else computed.
 */
function configOverrideVersion(override: unknown): string {
  return createHash('sha256')
    .update(JSON.stringify(override ?? {}))
    .digest('hex')
    .slice(0, 16);
}

/** Channel identities (name, or frequency when unnamed) in a config override. */
function channelKeys(override: unknown): string[] {
  const channels = (override as { channels?: unknown } | null | undefined)?.channels;
  if (!Array.isArray(channels)) return [];
  return channels.map((ch) => {
    const c = ch as Record<string, unknown>;
    const name = String(c['name'] ?? '').trim().toLowerCase();
    return name || `hz:${String(c['frequency'] ?? '')}`;
  });
}

/**
 * Map a DB NodeRow to a clean camelCase JSON shape, merging the live
 * hub status (online / last status frame / when it arrived) on top.
 */
function toApi(node: NodeRow, usernames?: Map<string, string>, surveying?: Map<string, number>) {
  const live = hub.liveStatus(node.id);
  return {
    // The id of the RF site survey running on this node, or null. Its channel
    // set is not its own while this is set.
    surveyingId: surveying?.get(node.id) ?? null,
    id: node.id,
    kind: node.kind,
    userId: node.user_id,
    ownerUsername: usernames?.get(node.user_id) ?? null,
    installId: node.install_id,
    name: node.name,
    enabled: node.enabled,
    feedEnabled: node.feed_enabled,
    configOverride: node.config_override,
    // Hand the client the version of the override it is about to edit, so a
    // PATCH can prove which one it was built from. See configOverrideVersion.
    configOverrideVersion: configOverrideVersion(node.config_override),
    configVersion: node.config_version,
    agentVersion: node.agent_version,
    sdrtrunkVersion: node.sdrtrunk_version,
    rdioVersion: node.rdio_version,
    os: node.os,
    arch: node.arch,
    localIp: node.local_ip,
    lastSeenAt: node.last_seen_at,
    notes: node.notes,
    createdAt: node.created_at,
    tokenPrefix: node.token_prefix,
    lat: node.lat,
    lon: node.lon,
    antennaHeightM: node.antenna_height_m,
    zone: node.zone,
    state: node.state,
    lga: node.lga,
    suburb: node.suburb,
    online: live.online,
    status: live.status,
    lastStatusAt: live.lastStatusAt,
    // Rolling 10-min relayed count — radio calls forwarded / pager messages
    // forwarded to Pagermon. Used by the staff activity chips.
    messagesLast10m: hub.uploadsInWindow(node.id),
    // The frequencies THIS node receives ({label, mhz, service}[]): its state's
    // plan, or its hand-entered test list while in testing mode (service null),
    // so the staff UI lists them without duplicating the plan table.
    pagerFrequencies: node.kind === 'pager'
      ? (pagerTestingOf(node) && pagerTestFrequenciesOf(node).length > 0
        ? pagerTestFrequenciesOf(node).map((f) => ({ ...f, service: null }))
        : pagerPlanWithServicesFor(node.state))
      : null,
    // Raw message capture (radio): when it ends, epoch ms, or null when one
    // is not running.
    rawLoggingUntil: node.kind === 'radio' && rawLoggingActive(node) ? rawLoggingUntilOf(node) : null,
    // Testing mode: the state plan replaced by pagerTestFrequencies, pages kept
    // out of Pagermon. The list is kept while off, for the drawer's editor.
    pagerTesting: node.kind === 'pager' ? pagerTestingOf(node) : null,
    pagerTestFrequencies: node.kind === 'pager' ? pagerTestFrequenciesOf(node) : null,
    // Pager tuner overrides (persisted); null when unset (agent uses defaults).
    pagerGain: node.kind === 'pager' ? pagerGainOf(node) ?? null : null,
    pagerPpm: node.kind === 'pager' ? pagerPpmOf(node) ?? null : null,
    // Self-update in progress (agent swapping/re-execing) — shown as "updating"
    // instead of offline during the brief disconnect.
    updating: hub.isUpdating(node.id),
    /** Which phase: 'checking' | 'fetching' | 'installing' (null = not updating). */
    updateStage: hub.updatingStage(node.id),
    // Pager: reader labels currently decoding (e.g. ['NSWRFS','FRNSW']).
    pagerDecoding: node.kind === 'pager' ? hub.pagerDecoding(node.id) : null,
    // ADS-B tuner overrides (persisted); null when unset. gain 'auto' means
    // agent-managed adaptive gain, not hardware AGC.
    adsbGain: node.kind === 'adsb' ? adsbGainOf(node) ?? null : null,
    adsbPpm: node.kind === 'adsb' ? adsbPpmOf(node) ?? null : null,
  };
}

const PatchSchema = z.object({
  // Node names are always auto-generated ({kind}-{user}-{uuid}); no rename.
  enabled: z.boolean().optional(),
  // Whether decoded calls are forwarded to the central rdio. Off by default so
  // an operator can verify config + reception before feeding the live system.
  feed_enabled: z.boolean().optional(),
  // Validated against the same schema configMerge consumes so staff can't
  // persist an override that would later break the config build.
  config_override: ConfigOverrideSchema.optional(),
  /**
   * The `configOverrideVersion` the client read before editing. Optional, and
   * when sent the write is a compare-and-set: a 409 rather than a blind
   * replace if the stored override moved underneath the editor. See the PATCH
   * handler for what moves it.
   */
  config_override_version: z.string().max(64).optional(),
  notes: z.string().max(4000).optional(),
});

// ---------------------------------------------------------------------------
// GET /api/nodes
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes', requireRole(canViewNodeData), async (c) => {
  try {
    const [nodes, usernames, surveying] = await Promise.all([
      listNodes(),
      getUsernameMap(),
      runningSurveys(),
    ]);
    // One query for the whole page rather than one per card.
    const uptime = await nodeUptimeMany(nodes.map((n) => n.id), '7d');
    return c.json({
      nodes: nodes.map((n) => {
        const u = uptime.get(n.id);
        return {
          ...toApi(n, usernames, surveying),
          uptimePct: u?.pct ?? null,
          uptimeRunMs: u?.currentRunMs ?? null,
          uptimeWindow: '7d',
        };
      }),
    });
  } catch (err) {
    log.error({ err }, 'Error listing nodes');
    return c.json({ error: 'Failed to list nodes' }, 500);
  }
});

// ---------------------------------------------------------------------------
// Global feeder config (synced to ALL nodes). Registered BEFORE /:id so the
// literal path wins over the :id param route.
//   GET /api/nodes/global-config  — current global config + version
//   PUT /api/nodes/global-config  — replace it, then fan out to every node
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes/global-config', requireRole(canViewNodeData), async (c) => {
  try {
    const config = await getGlobalConfig();
    return c.json({ config });
  } catch (err) {
    log.error({ err }, 'Error fetching global feeder config');
    return c.json({ error: 'Failed to fetch global config' }, 500);
  }
});

nodesRouter.put('/api/nodes/global-config', requireRole(canManageNodes), async (c) => {
  try {
    const body = await c.req.json().catch(() => null);
    // PATCH-style: the rdio side (agencies/rdioGroups/rdioTags) and the sdrtrunk
    // side (sdrtrunkConfig) are imported independently, so a body may carry only
    // one of them and must leave the other untouched. Fields present replace;
    // fields absent are kept from the current stored config.
    const parsed = GlobalConfigPatchSchema.safeParse(body);
    if (!parsed.success) {
      return c.json({ error: 'invalid global config', issues: parsed.error.issues }, 400);
    }
    const current = await getGlobalConfig();
    const merged = {
      agencies: parsed.data.agencies ?? current.agencies,
      rdioGroups: parsed.data.rdioGroups ?? current.rdioGroups,
      rdioTags: parsed.data.rdioTags ?? current.rdioTags,
      sdrtrunkConfig: parsed.data.sdrtrunkConfig ?? current.sdrtrunkConfig,
      defaults: parsed.data.defaults ?? current.defaults,
      colorPalette: parsed.data.colorPalette ?? current.colorPalette ?? [],
    };
    const config = await saveGlobalConfig(merged, c.get('userId') ?? null);
    // Fan the new config out to every online node so the fleet re-syncs.
    const fanout = await pushConfigToAllNodes();
    return c.json({ config, fanout });
  } catch (err) {
    log.error({ err }, 'Error saving global feeder config');
    return c.json({ error: 'Failed to save global config' }, 500);
  }
});

// ---------------------------------------------------------------------------
// Global auto-update switch. Registered BEFORE /:id so the literal path wins
// over the :id param route.
//   GET /api/nodes/auto-update  — current state
//   PUT /api/nodes/auto-update  — set it (nodes read it via the manifest and
//                                 pause AUTOMATIC self-updates while off)
//   POST /api/nodes/update-all  — force an update on every online node NOW,
//                                 regardless of the auto-update flag.
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes/auto-update', requireRole(canViewNodeData), async (c) => {
  try {
    return c.json({ enabled: await getAutoUpdate() });
  } catch (err) {
    log.error({ err }, 'Error fetching auto-update flag');
    return c.json({ error: 'Failed to fetch auto-update flag' }, 500);
  }
});

const AutoUpdateSchema = z.object({ enabled: z.boolean() });

nodesRouter.put('/api/nodes/auto-update', requireRole(canManageNodes), async (c) => {
  try {
    const body = await c.req.json().catch(() => null);
    const parsed = AutoUpdateSchema.safeParse(body);
    if (!parsed.success) {
      return c.json({ error: 'invalid body', details: parsed.error.issues }, 400);
    }
    await setAutoUpdate(parsed.data.enabled);
    return c.json({ enabled: parsed.data.enabled });
  } catch (err) {
    log.error({ err }, 'Error setting auto-update flag');
    return c.json({ error: 'Failed to set auto-update flag' }, 500);
  }
});

nodesRouter.post('/api/nodes/update-all', requireRole(canManageNodes), async (c) => {
  try {
    const nodes = await listNodes();
    // Any node with a live agent connection can be told to update. Manual
    // updates ALWAYS trigger, ignoring the auto-update flag (that flag only
    // gates the agent's own automatic passes).
    //
    // Deliberately NOT filtered on n.enabled: that flag means CAPTURE off —
    // the decoder is paused, the agent is connected and updatable. The old
    // filter predates that meaning and silently froze paused nodes out of
    // updates ("Update triggered on 4 of 4" with five agents online — the
    // fifth had capture off and was never even counted).
    const online = nodes.filter((n) => hub.isOnline(n.id));
    let triggered = 0;
    await Promise.all(
      online.map(async (n) => {
        const r = await hub.sendCmd(n.id, 'update');
        if (r.ok) triggered += 1;
      }),
    );
    return c.json({ triggered, total: online.length });
  } catch (err) {
    log.error({ err }, 'Error triggering update-all');
    return c.json({ error: 'Failed to trigger update-all' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/nodes/:id
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes/:id', requireRole(canViewNodeData), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    return c.json(toApi(node));
  } catch (err) {
    log.error({ err, id }, 'Error fetching node');
    return c.json({ error: 'Failed to fetch node' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/nodes/:id/chanmgr-log — the automatic channel manager's audit log
// (auto-stops, each retest with its verdict, restores). Last 50, newest first;
// persisted server-side so it survives agent restarts and offline nodes.
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes/:id/chanmgr-log', requireRole(canViewNodeData), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    return c.json({ entries: await listChanMgrLog(id) });
  } catch (err) {
    log.error({ err, id }, 'Error fetching chanmgr log');
    return c.json({ error: 'Failed to fetch log' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/nodes/:id/grn-sites — the GRN dataset as channel candidates for
// ONE node: every site with a usable control frequency, ranked by how near it
// is (straight-line from the node's pin when it has one, otherwise by how many
// council borders away the site sits). The parsing is the survey's own, so a
// site added by hand here gets exactly the frequency a survey would have
// tested. Sites whose control channel the dataset does not state are returned
// too, flagged — staff can see they exist and why they cannot be added.
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes/:id/grn-sites', requireRole(canViewNodeData), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    const sites = await allTaggedSites();
    const depths = node.lga
      ? await lgaRingDepths(node.state ?? 'NSW', node.lga, 4)
      : new Map<string, number>();
    const hasPin = typeof node.lat === 'number' && typeof node.lon === 'number';

    const rows = sites.map((s) => ({
      name: s.name,
      grnKey: s.grnKey,
      lga: s.lga,
      state: s.state,
      suburb: s.suburb,
      system: s.system,
      mhz: s.mhz,
      altMhz: s.altMhz,
      // Why a site cannot be added, in the dataset's own words.
      note: s.mhz === null
        ? (s.rawCc ? `control channel not usable: "${s.rawCc.slice(0, 60)}"` : 'no control channel listed')
        : null,
      km: hasPin && s.lat !== null && s.lon !== null
        ? Math.round(haversineKm(node.lat as number, node.lon as number, s.lat, s.lon) * 10) / 10
        : null,
      ring: s.lga !== null && depths.has(s.lga) ? depths.get(s.lga)! : null,
    }));

    rows.sort((a, b) => {
      if (a.km !== null && b.km !== null) return a.km - b.km;
      if (a.km !== null) return -1;
      if (b.km !== null) return 1;
      return (a.ring ?? 99) - (b.ring ?? 99) || a.name.localeCompare(b.name);
    });
    return c.json({ sites: rows, nodeLga: node.lga, located: hasPin });
  } catch (err) {
    log.error({ err, id }, 'Error listing GRN sites for node');
    return c.json({ error: 'Failed to list sites' }, 500);
  }
});

/** Great-circle distance in km. Display-only ranking, so the spherical
 *  approximation is ample. */
function haversineKm(lat1: number, lon1: number, lat2: number, lon2: number): number {
  const R = 6371;
  const toRad = (d: number) => (d * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2 +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.min(1, Math.sqrt(a)));
}

// ---------------------------------------------------------------------------
// GET /api/nodes/:id/site-surveys — the node's RF survey history: every run
// with every site tested (passes, failures, skips). Staff view tier.
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes/:id/site-surveys', requireRole(canViewNodeData), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    return c.json({ surveys: await listSurveys(id), passPct: SURVEY_PASS_PCT });
  } catch (err) {
    log.error({ err, id }, 'Error fetching site surveys');
    return c.json({ error: 'Failed to fetch surveys' }, 500);
  }
});

// ---------------------------------------------------------------------------
// PUT /api/nodes/:id/location — staff edit of a node's location. The owner
// path (feeder.ts) stays; this exists so staff can fix a missing/wrong LGA
// before running a survey without waiting on the owner.
// ---------------------------------------------------------------------------
const StaffAreaLocationSchema = z.object({
  state: z.enum(AU_STATES as unknown as [string, ...string[]]),
  lga: z.string().trim().min(1).max(120),
  suburb: z.string().trim().max(120).optional(),
  // The pin is OPTIONAL here on purpose: staff fixing a node's council area
  // must not silently wipe the antenna position its owner set. Omit the keys
  // and setNodeLocation leaves them alone; send null to clear them.
  lat: z.number().min(-90).max(90).nullable().optional(),
  lon: z.number().min(-180).max(180).nullable().optional(),
});
const StaffAdsbLocationSchema = z.object({
  lat: z.number().min(-90).max(90),
  lon: z.number().min(-180).max(180),
  antennaHeightM: z.number().min(0).max(500).nullable().optional(),
});
nodesRouter.put('/api/nodes/:id/location', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    const body = await c.req.json().catch(() => ({}));
    const parsed =
      node.kind === 'adsb'
        ? StaffAdsbLocationSchema.safeParse(body)
        : StaffAreaLocationSchema.safeParse(body);
    if (!parsed.success) {
      return c.json({ error: 'invalid location', details: parsed.error.issues }, 400);
    }
    const updated = await setNodeLocation(id, {
      ...parsed.data,
      ...(node.kind !== 'adsb' ? { suburb: (parsed.data as { suburb?: string }).suburb ?? null } : {}),
    });
    if (node.kind !== 'radio') await pushConfigToNode(id).catch(() => undefined);
    return c.json({ node: updated ? toApi(updated) : null });
  } catch (err) {
    log.error({ err, id }, 'Error setting node location (staff)');
    return c.json({ error: 'Failed to set location' }, 500);
  }
});

// ---------------------------------------------------------------------------
// PATCH /api/nodes/:id
// ---------------------------------------------------------------------------
nodesRouter.patch('/api/nodes/:id', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const body = (await c.req.json().catch(() => ({}))) as unknown;
    const parsed = PatchSchema.safeParse(body);
    if (!parsed.success) {
      return c.json({ error: 'invalid body', details: parsed.error.issues }, 400);
    }
    const { config_override_version: sentVersion, ...rest } = parsed.data;
    const patch: NodePatch = {
      ...rest,
      config_override: parsed.data.config_override as
        | Record<string, unknown>
        | undefined,
    };

    // A config_override PATCH is a whole-document replace, and the document
    // can move underneath the editor: appendWinnerChannels adds a site
    // survey's winning channels server-side, under FOR UPDATE, while the
    // drawer that started the survey stays open for the 45 minutes it runs.
    // The next tuner tweak or channel save from that drawer then PATCHes the
    // PRE-survey channel list back, pushConfigToNode stops those channels on
    // the node, and staff are told "Config saved" while the survey record
    // still says N added.
    //
    // So a client may prove which version it edited, and a mismatch is a 409
    // carrying the current document to rebuild from. The check is a read then
    // a write rather than one statement, because the comparison is a hash SQL
    // cannot compute; the window that leaves is the milliseconds between two
    // queries, against the window it closes, which is tens of minutes.
    //
    // A PATCH that sends no version is still accepted — the staff drawer does
    // not send one yet — but what it would discard is logged, so the loss
    // stops being invisible.
    if (patch.config_override !== undefined) {
      const stored = await getNode(id);
      if (!stored) return c.json({ error: 'node not found' }, 404);
      const storedVersion = configOverrideVersion(stored.config_override);
      if (sentVersion !== undefined && sentVersion !== storedVersion) {
        log.warn(
          { id, sent: sentVersion, stored: storedVersion },
          'node PATCH rejected: config_override changed since the client read it',
        );
        return c.json(
          {
            error: 'config_changed',
            message:
              "This node's configuration changed since you loaded it — a site survey " +
              'may have added channels. Reload the node and apply your change again.',
            configOverride: stored.config_override,
            configOverrideVersion: storedVersion,
          },
          409,
        );
      }
      if (sentVersion === undefined) {
        const incoming = new Set(channelKeys(patch.config_override));
        const dropped = channelKeys(stored.config_override).filter((k) => !incoming.has(k));
        if (dropped.length > 0) {
          log.warn(
            { id, dropped, version: storedVersion },
            'node PATCH drops stored channels and carried no config_override_version',
          );
        }
      }
    }

    const updated = await updateNode(id, patch);
    if (!updated) return c.json({ error: 'node not found' }, 404);
    // enabled (capture on/off), feed_enabled (upload on/off), and config_override
    // all reach the live agent via a config push — NOT by dropping the socket.
    // The agent stays connected; enabled=false stops capture, feed=false disables
    // the rdio downstream. Best-effort: offline just means it applies at next hello.
    const pushRelevant =
      patch.enabled !== undefined ||
      patch.feed_enabled !== undefined ||
      patch.config_override !== undefined;
    if (pushRelevant && hub.isOnline(id)) {
      try {
        await pushConfigToNode(id);
      } catch (err) {
        log.warn({ err, id }, 'config push after PATCH failed');
      }
    }
    return c.json(toApi(updated));
  } catch (err) {
    log.error({ err, id }, 'Error updating node');
    return c.json({ error: 'Failed to update node' }, 500);
  }
});

// ---------------------------------------------------------------------------
// PUT /api/nodes/:id/pager-tuning — staff set a pager node's tuner-gain / ppm
// overrides (applied to all readers). Persisted + pushed live. Each field is
// optional: send a value to set it, null to clear (revert to agent default),
// or omit to leave it unchanged. gain: 0–60 dB or "auto" (hardware AGC);
// ppm: -200..200. Both are stored as config_override keys, so they survive
// restarts/updates.
// ---------------------------------------------------------------------------
const PagerTuningSchema = z
  .object({
    gain: z.union([z.literal('auto'), z.number().min(0).max(60), z.null()]).optional(),
    ppm: z.union([z.number().int().min(-200).max(200), z.null()]).optional(),
  })
  .refine((v) => v.gain !== undefined || v.ppm !== undefined, {
    message: 'provide gain and/or ppm',
  });
nodesRouter.put('/api/nodes/:id/pager-tuning', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    if (node.kind !== 'pager') return c.json({ error: 'not a pager node' }, 400);
    const parsed = PagerTuningSchema.safeParse(await c.req.json().catch(() => ({})));
    if (!parsed.success) return c.json({ error: 'invalid tuning' }, 400);

    const patch: { gain?: string | null; ppm?: number | null } = {};
    if (parsed.data.gain !== undefined) {
      patch.gain = parsed.data.gain === null ? null : String(parsed.data.gain);
    }
    if (parsed.data.ppm !== undefined) patch.ppm = parsed.data.ppm;

    const updated = await setPagerTuning(id, patch);
    if (!updated) return c.json({ error: 'update failed' }, 500);
    await pushConfigToNode(id).catch(() => {}); // apply live if online
    return c.json(toApi(updated));
  } catch (err) {
    log.error({ err, id }, 'Error setting pager tuning');
    return c.json({ error: 'Failed to set tuner overrides' }, 500);
  }
});

// ---------------------------------------------------------------------------
// PUT /api/nodes/:id/pager-testing — staff put a pager node into (or out of)
// testing mode. While testing, the node receives ONLY the frequencies given
// here instead of its state's plan, and its pages stay in the staff drawer:
// pager-upload neither forwards them to Pagermon nor stores them. Body:
// { enabled, frequencies? }; frequencies replace the stored list, which is
// kept when testing is turned off. Turning it on needs at least one frequency,
// sent or already stored. Persisted + pushed live.
// ---------------------------------------------------------------------------
const PagerTestingSchema = z.object({
  enabled: z.boolean(),
  frequencies: z
    .array(z.object({
      label: z.string().regex(PAGER_TEST_LABEL_RE),
      mhz: z.number().min(PAGER_TEST_MIN_MHZ).max(PAGER_TEST_MAX_MHZ),
    }))
    .min(1)
    .max(PAGER_TEST_MAX_FREQS)
    .refine((fs) => new Set(fs.map((f) => f.label)).size === fs.length, { message: 'labels must be unique' })
    .optional(),
});
nodesRouter.put('/api/nodes/:id/pager-testing', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    if (node.kind !== 'pager') return c.json({ error: 'not a pager node' }, 400);
    const parsed = PagerTestingSchema.safeParse(await c.req.json().catch(() => ({})));
    if (!parsed.success) return c.json({ error: 'invalid testing settings' }, 400);
    if (parsed.data.enabled && !parsed.data.frequencies && pagerTestFrequenciesOf(node).length === 0) {
      return c.json({ error: 'testing needs at least one frequency' }, 400);
    }

    const updated = await setPagerTesting(id, parsed.data);
    if (!updated) return c.json({ error: 'update failed' }, 500);
    await pushConfigToNode(id).catch(() => {}); // apply live if online
    return c.json(toApi(updated));
  } catch (err) {
    log.error({ err, id }, 'Error setting pager testing mode');
    return c.json({ error: 'Failed to set testing mode' }, 500);
  }
});

// ---------------------------------------------------------------------------
// Raw message capture (radio nodes). Staff start a timed capture; for that
// long the node's SDR-Trunk writes its decoded-message logs and the agent
// uploads them (POST /api/node-ingest/raw-log). See services/nodes/rawLogs.ts.
//
//   PUT    /api/nodes/:id/raw-logging   { enabled, minutes? }  start / stop
//   GET    /api/nodes/:id/raw-logs                              stored files
//   GET    /api/nodes/:id/raw-logs/:name                        download one
//   DELETE /api/nodes/:id/raw-logs                              delete them all
// ---------------------------------------------------------------------------
const RawLoggingSchema = z.object({
  enabled: z.boolean(),
  minutes: z.number().int().min(5).max(RAW_LOG_MAX_MINUTES).optional(),
});

/** One pending "capture is over, push the config that turns logging off" per
 *  node. In memory: after a restart the node's next upload triggers the push
 *  instead (api/node-ingest.ts). */
const rawLoggingTimers = new Map<string, NodeJS.Timeout>();

function armRawLoggingEnd(id: string, untilMs: number): void {
  const old = rawLoggingTimers.get(id);
  if (old) clearTimeout(old);
  const timer = setTimeout(() => {
    rawLoggingTimers.delete(id);
    void pushConfigToNode(id).catch(() => {});
  }, Math.max(0, untilMs - Date.now()) + 1000);
  timer.unref();
  rawLoggingTimers.set(id, timer);
}

nodesRouter.put('/api/nodes/:id/raw-logging', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    if (node.kind !== 'radio') return c.json({ error: 'not a radio node' }, 400);
    const parsed = RawLoggingSchema.safeParse(await c.req.json().catch(() => ({})));
    if (!parsed.success) return c.json({ error: 'invalid capture settings' }, 400);

    // Stopping sets the end to now rather than removing it, so the files the
    // node has not sent yet are still accepted.
    const until = parsed.data.enabled
      ? Date.now() + (parsed.data.minutes ?? RAW_LOG_DEFAULT_MINUTES) * 60_000
      : Date.now();
    const updated = await setRawLoggingUntil(id, until);
    if (!updated) return c.json({ error: 'update failed' }, 500);
    if (parsed.data.enabled) armRawLoggingEnd(id, until);
    else {
      const old = rawLoggingTimers.get(id);
      if (old) clearTimeout(old);
      rawLoggingTimers.delete(id);
    }
    await pushConfigToNode(id).catch(() => {}); // apply live if online
    return c.json(toApi(updated));
  } catch (err) {
    log.error({ err, id }, 'Error setting raw message capture');
    return c.json({ error: 'Failed to set raw message capture' }, 500);
  }
});

nodesRouter.get('/api/nodes/:id/raw-logs', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  const node = await getNode(id);
  if (!node) return c.json({ error: 'node not found' }, 404);
  const files = await listRawLogs(id);
  return c.json({
    until: rawLoggingActive(node) ? rawLoggingUntilOf(node) : null,
    files,
    bytes: files.reduce((n, f) => n + f.bytes, 0),
  });
});

nodesRouter.get('/api/nodes/:id/raw-logs/:name', requireRole(canManageNodes), async (c) => {
  const file = rawLogPath(c.req.param('id'), c.req.param('name'));
  if (!file) return c.json({ error: 'not found' }, 404);
  let size: number;
  try {
    const st = await stat(file);
    if (!st.isFile()) return c.json({ error: 'not found' }, 404);
    size = st.size;
  } catch {
    return c.json({ error: 'not found' }, 404);
  }
  return new Response(Readable.toWeb(createReadStream(file)) as ReadableStream, {
    headers: {
      'Content-Type': 'application/gzip',
      'Content-Length': String(size),
      'Content-Disposition': `attachment; filename="${c.req.param('name')}"`,
      'Cache-Control': 'no-store',
    },
  });
});

nodesRouter.delete('/api/nodes/:id/raw-logs', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  const node = await getNode(id);
  if (!node) return c.json({ error: 'node not found' }, 404);
  return c.json({ ok: true, removed: await clearRawLogs(id) });
});

// ---------------------------------------------------------------------------
// PUT /api/nodes/:id/adsb-tuning — staff set an ADS-B node's gain / ppm.
// Persisted + pushed live. Send a value to set, null to clear (revert to the
// decoder's default), or omit to leave unchanged.
//
// gain accepts "auto" — agent-managed adaptive gain, the recommended setting —
// or a fixed 0-49.6 dB. "auto" is NOT the dongle's hardware AGC, which decodes
// 1090 poorly; the agent runs an autogain loop off the decoder's own
// statistics, because the right gain depends on each site's antenna, cabling
// and RF neighbours and no single number suits a national fleet.
//
// Antenna position is deliberately NOT tunable here: it comes from the node's
// own lat/lon, set with the map pin at creation.
// ---------------------------------------------------------------------------
const AdsbTuningSchema = z
  .object({
    // 49.6 dB is the top step on an R820T/R820T2, the tuner in essentially
    // every RTL dongle; values above it are silently clamped by librtlsdr.
    gain: z.union([z.literal('auto'), z.number().min(0).max(49.6), z.null()]).optional(),
    // Tighter than the pager route's +/-200: a 1090 MHz dongle needing more
    // than 100 ppm of correction is faulty, not miscalibrated.
    ppm: z.union([z.number().int().min(-100).max(100), z.null()]).optional(),
  })
  .refine((v) => v.gain !== undefined || v.ppm !== undefined, {
    message: 'provide gain and/or ppm',
  });
nodesRouter.put('/api/nodes/:id/adsb-tuning', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    if (node.kind !== 'adsb') return c.json({ error: 'not an adsb node' }, 400);
    const parsed = AdsbTuningSchema.safeParse(await c.req.json().catch(() => ({})));
    if (!parsed.success) return c.json({ error: 'invalid tuning' }, 400);

    const patch: { gain?: string | null; ppm?: number | null } = {};
    if (parsed.data.gain !== undefined) {
      patch.gain = parsed.data.gain === null ? null : String(parsed.data.gain);
    }
    if (parsed.data.ppm !== undefined) patch.ppm = parsed.data.ppm;

    const updated = await setAdsbTuning(id, patch);
    if (!updated) return c.json({ error: 'update failed' }, 500);
    await pushConfigToNode(id).catch(() => {}); // apply live if online
    return c.json(toApi(updated));
  } catch (err) {
    log.error({ err, id }, 'Error setting adsb tuning');
    return c.json({ error: 'Failed to set tuner overrides' }, 500);
  }
});

// ---------------------------------------------------------------------------
// PUT /api/nodes/:id/state — staff move a pager node to another Australian
// state (+ its LGA tag). The state selects both the Pagermon the relay
// forwards into and the frequency plan, so the config is re-pushed live; the
// antenna pin is left untouched.
// ---------------------------------------------------------------------------
const NodeStateSchema = z.object({
  state: z.enum(AU_STATES as unknown as [string, ...string[]]),
  lga: z.string().trim().min(1).max(120),
});
nodesRouter.put('/api/nodes/:id/state', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    if (node.kind !== 'pager') return c.json({ error: 'not a pager node' }, 400);
    const parsed = NodeStateSchema.safeParse(await c.req.json().catch(() => ({})));
    if (!parsed.success) return c.json({ error: 'invalid state/lga' }, 400);
    const updated = await setNodeLocation(id, { state: parsed.data.state, lga: parsed.data.lga });
    if (!updated) return c.json({ error: 'update failed' }, 500);
    await pushConfigToNode(id).catch(() => {}); // retune live if online
    return c.json(toApi(updated));
  } catch (err) {
    log.error({ err, id }, 'Error setting node state');
    return c.json({ error: 'Failed to set node state' }, 500);
  }
});

// ---------------------------------------------------------------------------
// POST /api/nodes/:id/cmd  — send a command to a live agent.
// ---------------------------------------------------------------------------
nodesRouter.post('/api/nodes/:id/cmd', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const body = (await c.req.json().catch(() => ({}))) as {
      action?: string;
      args?: unknown;
    };
    const action = body.action;
    if (typeof action !== 'string' || !action) {
      return c.json({ error: 'action is required' }, 400);
    }
    if (!isAgentCommandAction(action)) {
      return c.json({ error: 'unknown action' }, 400);
    }
    if (!hub.isOnline(id)) {
      return c.json({ error: 'node offline' }, 409);
    }
    // Site surveys are orchestrated server-side: candidates come from the
    // node's LGA neighbourhood, never from the browser.
    const sv = await handleSurveyCommand(id, action, body.args, (c.get('userId') as string | undefined) ?? null);
    if (sv) return c.json(sv, sv.ok ? 200 : 502);
    const r = await hub.sendCmd(id, action, body.args);
    return c.json(r, r.ok ? 200 : 502);
  } catch (err) {
    log.error({ err, id }, 'Error sending node command');
    return c.json({ error: 'Failed to send command' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/nodes/:id/config
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes/:id/config', requireRole(canViewNodeData), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    // Full merged preview: base presets + this node's override, exactly what
    // a push would send. `appliedVersion` is the version the agent last ACKed
    // (nodes.config_version), so staff can see when a push is pending.
    let payload;
    try {
      payload = await buildConfigPayload(node);
    } catch (err) {
      log.warn({ err, id }, 'config preview: presets unavailable');
      return c.json({ error: 'presets unavailable' }, 503);
    }
    return c.json({
      configOverride: node.config_override,
      appliedVersion: node.config_version,
      payload,
    });
  } catch (err) {
    log.error({ err, id }, 'Error fetching node config');
    return c.json({ error: 'Failed to fetch node config' }, 500);
  }
});

// ---------------------------------------------------------------------------
// POST /api/nodes/:id/push-config — force a config push to the live agent.
// 409 if the node is offline; 503 if the presets can't be loaded.
// ---------------------------------------------------------------------------
nodesRouter.post('/api/nodes/:id/push-config', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const node = await getNode(id);
    if (!node) return c.json({ error: 'node not found' }, 404);
    if (!hub.isOnline(id)) return c.json({ error: 'node offline' }, 409);
    const r = await pushConfigToNode(id);
    if (!r.sent) {
      if (r.reason === 'presets_unavailable') {
        return c.json({ error: 'presets unavailable' }, 503);
      }
      if (r.reason === 'offline') return c.json({ error: 'node offline' }, 409);
      return c.json({ error: 'push failed' }, 502);
    }
    return c.json({ ok: true, configVersion: r.configVersion });
  } catch (err) {
    log.error({ err, id }, 'Error pushing node config');
    return c.json({ error: 'Failed to push config' }, 500);
  }
});

// ---------------------------------------------------------------------------
// GET /api/nodes/:id/stats
// ---------------------------------------------------------------------------
nodesRouter.get('/api/nodes/:id/stats', requireRole(canViewNodeData), async (c) => {
  const id = c.req.param('id');
  try {
    const raw = parseInt(c.req.query('days') ?? '30', 10);
    const days = Number.isFinite(raw) ? Math.min(365, Math.max(1, raw)) : 30;
    const stats = await getNodeStats(id, days);
    return c.json({ stats });
  } catch (err) {
    log.error({ err, id }, 'Error fetching node stats');
    return c.json({ error: 'Failed to fetch node stats' }, 500);
  }
});

// ---------------------------------------------------------------------------
// POST /api/nodes — staff-create a node for a user (name + kind). Mints the
// node's own token, returned ONCE (bake it into the installer now).
// ---------------------------------------------------------------------------
const CreateSchema = z
  .object({
    userId: z.string().min(1),
    kind: z.string().refine(isNodeKind, 'invalid node kind'),
    // Radio and pager nodes both give state + lga (+ optional suburb) — the
    // same per-kind rule as the owner-facing create in feeder.ts. A radio
    // node's LGA is what its RF site survey searches from, so a node created
    // without one cannot be surveyed until someone sets it.
    zone: z.string().min(1).refine(isValidZone, 'unknown zone').optional(),
    state: z.enum(AU_STATES as unknown as [string, ...string[]]).optional(),
    lga: z.string().trim().min(1).max(120).optional(),
    suburb: z.string().trim().max(120).optional(),
  })
  .superRefine((v, ctx) => {
    if (v.kind === 'adsb') return; // located by its pin alone
    if (!v.state) ctx.addIssue({ code: z.ZodIssueCode.custom, path: ['state'], message: 'state required' });
    if (!v.lga) ctx.addIssue({ code: z.ZodIssueCode.custom, path: ['lga'], message: 'lga required' });
  });
nodesRouter.post('/api/nodes', requireRole(canManageNodes), async (c) => {
  try {
    const parsed = CreateSchema.safeParse(await c.req.json().catch(() => ({})));
    if (!parsed.success) {
      return c.json({ error: 'invalid body', details: parsed.error.issues }, 400);
    }
    const { userId, kind, zone, state, lga, suburb } = parsed.data;
    if ((await countNodesForUser(userId)) >= MAX_NODES_PER_USER) {
      return c.json({ error: 'node limit reached for this user' }, 429);
    }
    const name = autoNodeName(kind, await getUsername(userId));
    const { token, tokenHash, tokenPrefix } = mintNodeToken();
    const node = await createNode(userId, name, kind, tokenHash, tokenPrefix, {
      // zone is legacy and radio-only: accepted so an older caller still
      // works, never required, and never the thing anything reads first.
      zone: kind === 'radio' ? zone ?? null : null,
      state: state ?? null,
      lga: lga ?? null,
      suburb: suburb ?? null,
    });
    if (!node) return c.json({ error: 'registry unavailable' }, 503);
    c.header('Cache-Control', 'no-store');
    return c.json({ node: toApi(node), token });
  } catch (err) {
    log.error({ err }, 'Error creating node');
    return c.json({ error: 'Failed to create node' }, 500);
  }
});

// ---------------------------------------------------------------------------
// POST /api/nodes/:id/rotate-token — new per-node token, returned ONCE.
// Invalidates the old token, drops the live agent, and resets TOFU binding so
// a re-provisioned machine can re-bind.
// ---------------------------------------------------------------------------
nodesRouter.post('/api/nodes/:id/rotate-token', requireRole(canManageNodes), async (c) => {
  const id = c.req.param('id');
  try {
    const { token, tokenHash, tokenPrefix } = mintNodeToken();
    const ok = await rotateNodeToken(id, tokenHash, tokenPrefix);
    if (!ok) return c.json({ error: 'node not found' }, 404);
    _clearNodeTokenCache();
    hub.forceDisconnectAgent(id, 'token rotated');
    c.header('Cache-Control', 'no-store');
    return c.json({ token });
  } catch (err) {
    log.error({ err, id }, 'Error rotating node token');
    return c.json({ error: 'Failed to rotate token' }, 500);
  }
});

// ---------------------------------------------------------------------------
// DELETE /api/nodes/:id — owner-only (destructive; matches DELETE /users/:id).
// Hard-revokes the node's token (no auto-link recreates it).
// ---------------------------------------------------------------------------
nodesRouter.delete('/api/nodes/:id', requireRole(isOwner), async (c) => {
  const id = c.req.param('id');
  try {
    // Coordinated-delete: if the agent is online, tell it to wipe its own
    // credentials + exit, then wait for the ack before removing the row.
    // Avoids the deleted-but-still-polling zombie agents we used to see
    // (silent 30s backoff on 401, never self-correcting). The sweeper is
    // the backstop for ignored/lost messages — see nodeDelete.ts.
    //
    // Order matters: mark-pending FIRST (which is also the row-existence
    // check) so a stale hub entry pointing at a row that's already gone
    // never triggers a nodeDelete to the ghost agent. If marking fails,
    // nothing has been sent and we 404 clean.
    const marked = await markNodeDeletePending(id);
    if (!marked) {
      // Row does not exist. If the hub still thinks it has an agent for
      // this id, that's a stale entry — clean it up defensively so the
      // next request for this id starts from a clean slate.
      hub.clearNode(id);
      return c.json({ error: 'node not found' }, 404);
    }
    // Row exists and is now marked pending. If the agent is online, send
    // nodeDelete and return 202 Accepted — the ack handler will finalise.
    const online = hub.sendToAgent(id, 'nodeDelete');
    if (online) {
      log.info({ id }, 'node delete sent to online agent; awaiting ack');
      return c.json(
        { ok: true, pending: true, reason: 'awaiting agent ack' },
        202,
      );
    }
    // Agent is offline — finalise now. The delete_pending flag we just set
    // goes away with the row in finaliseNodeDelete → deleteNode. If this
    // handler is interrupted between mark and finalise (process restart),
    // the sweeper picks it up after PENDING_TIMEOUT_MS.
    hub.forceDisconnectAgent(id);
    await finaliseNodeDelete(id, 'immediate');
    return c.json({ ok: true });
  } catch (err) {
    log.error({ err, id }, 'Error deleting node');
    return c.json({ error: 'Failed to delete node' }, 500);
  }
});
