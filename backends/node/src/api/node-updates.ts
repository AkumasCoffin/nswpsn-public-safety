/**
 * Node self-update manifest.
 *
 *   GET /api/node-updates/manifest  — node-authenticated (X-Node-Token). The
 *       agent polls this on start / every 6h / on cmd{action:'update'} to see
 *       if a newer agent / sdrtrunk / rdio build is available.
 *   GET /api/nodes/versions         — staff (owner|dev). Same manifest plus a
 *       note, so the Nodes tab can show the current published versions.
 *
 * The manifest itself is a static JSON file (assets/node-versions.json),
 * copied to dist/assets on build. The '/api/node-updates/' prefix is exempt
 * from the site NSWPSN_API_KEY gate (see services/auth/apiKey.ts) because the
 * node authenticates with its feeder token, exactly like /api/node-ingest/.
 */
import { Hono } from 'hono';
import { readFileSync, existsSync, openSync, fstatSync, closeSync } from 'node:fs';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { config } from '../config.js';
import { log } from '../lib/log.js';
import { requireRole, canManageNodes } from '../services/auth/roles.js';
import { resolveNodeToken } from '../services/auth/nodeToken.js';
import { getAutoUpdate } from '../services/nodes/globalConfig.js';

export const nodeUpdatesRouter = new Hono();

const HERE = path.dirname(fileURLToPath(import.meta.url));
// Candidates, in order: dist/assets (copied on build, prod) then the source
// assets dir (dev via tsx, where this module runs from src/api).
const MANIFEST_CANDIDATES = [
  path.resolve(HERE, '../assets/node-versions.json'), // dist/api → dist/assets
  path.resolve(HERE, '../../assets/node-versions.json'), // src/api → <backend>/assets
];

// Resolve a relative NODE_DOWNLOADS_DIR against the backend module dir, NOT
// process.cwd(): pm2 keeps whatever cwd it was first started with (often the
// webroot, not backends/node), so a cwd-relative resolve would miss the
// downloads dir and leave every computed sha256 empty — which the agent reads
// as "no update available". HERE is <backend>/dist/api (prod) or <backend>/
// src/api (dev); '../..' is <backend> in both, so the default '../../downloads'
// lands on <webroot>/downloads regardless of cwd.
const BACKEND_DIR = path.resolve(HERE, '../..');
const DOWNLOADS_DIR = path.isAbsolute(config.NODE_DOWNLOADS_DIR)
  ? config.NODE_DOWNLOADS_DIR
  : path.resolve(BACKEND_DIR, config.NODE_DOWNLOADS_DIR);

export interface Manifest {
  [component: string]:
    | {
        version: string;
        urls: Record<string, string>;
        sha256: Record<string, string>;
        /** ed25519 signature per platform (base64), see scripts/sign-node-artifacts.mjs. */
        sig?: Record<string, string>;
      }
    | string;
}

/** downloads/node-signatures.json, as written by scripts/sign-node-artifacts.mjs. */
export interface SignatureDoc {
  v?: number;
  signed?: Record<string, Record<string, unknown>>;
}

let baseCache: Manifest | null = null;
function loadBaseManifest(): Manifest {
  if (baseCache) return baseCache;
  for (const p of MANIFEST_CANDIDATES) {
    if (existsSync(p)) {
      baseCache = JSON.parse(readFileSync(p, 'utf8')) as Manifest;
      return baseCache;
    }
  }
  throw new Error(`node-versions.json not found in: ${MANIFEST_CANDIDATES.join(', ')}`);
}

// sha256 cache keyed by file path, invalidated when the file's mtime/size
// changes (i.e. a new artifact was placed) so a big zip is hashed only once.
const shaCache = new Map<string, { mtimeMs: number; size: number; hash: string }>();
function sha256OfDownload(filename: string): string {
  const p = path.join(DOWNLOADS_DIR, filename);
  let fd: number;
  try {
    fd = openSync(p, 'r');
  } catch {
    return ''; // not present → empty sha means "no update available"
  }
  try {
    // Stat AND read through the SAME file descriptor so the file can't be
    // swapped between the check and the read (no TOCTOU): the cache key and the
    // hash always describe the exact same bytes.
    const st = fstatSync(fd);
    const cached = shaCache.get(p);
    if (cached && cached.mtimeMs === st.mtimeMs && cached.size === st.size) return cached.hash;
    const hash = createHash('sha256').update(readFileSync(fd)).digest('hex');
    shaCache.set(p, { mtimeMs: st.mtimeMs, size: st.size, hash });
    return hash;
  } finally {
    closeSync(fd);
  }
}

/**
 * Attach a `sig` map to each component, taking a signature only when it was
 * made over exactly the version and sha256 being served. A stale signature
 * (new binary built, signer not yet re-run) is dropped rather than served, so
 * an agent that checks signatures skips that update instead of failing on a
 * mismatch it can't explain. Agents built without a key ignore `sig`.
 */
export function attachSignatures(manifest: Manifest, doc: SignatureDoc | null): Manifest {
  const signed = doc && doc.v === 1 && doc.signed && typeof doc.signed === 'object' ? doc.signed : null;
  for (const [key, comp] of Object.entries(manifest)) {
    if (!comp || typeof comp === 'string' || !comp.urls) continue;
    delete comp.sig;
    const entry = signed?.[key];
    if (!entry || entry['version'] !== comp.version) continue;
    const sig: Record<string, string> = {};
    for (const platform of Object.keys(comp.urls)) {
      const e = entry[platform] as { sha256?: unknown; sig?: unknown } | undefined;
      const served = (comp.sha256?.[platform] ?? '').toLowerCase();
      if (
        e &&
        typeof e.sha256 === 'string' &&
        typeof e.sig === 'string' &&
        served !== '' &&
        e.sha256.toLowerCase() === served
      ) {
        sig[platform] = e.sig;
      }
    }
    if (Object.keys(sig).length) comp.sig = sig;
  }
  return manifest;
}

// node-signatures.json, re-read when its mtime or size changes.
let sigCache: { mtimeMs: number; size: number; doc: SignatureDoc | null } | null = null;
function loadSignatureDoc(): SignatureDoc | null {
  const p = path.join(DOWNLOADS_DIR, 'node-signatures.json');
  let fd: number;
  try {
    fd = openSync(p, 'r');
  } catch {
    return null; // not signed yet: agents with a key skip updates, others carry on
  }
  try {
    const st = fstatSync(fd);
    if (sigCache && sigCache.mtimeMs === st.mtimeMs && sigCache.size === st.size) return sigCache.doc;
    let doc: SignatureDoc | null = null;
    try {
      doc = JSON.parse(readFileSync(fd, 'utf8')) as SignatureDoc;
    } catch (err) {
      log.warn({ err }, 'node-signatures.json unreadable; serving the manifest unsigned');
    }
    sigCache = { mtimeMs: st.mtimeMs, size: st.size, doc };
    return doc;
  } finally {
    closeSync(fd);
  }
}

/**
 * The served manifest: the committed versions + urls, with sha256 computed
 * from whatever artifacts are actually present in the downloads dir. So an
 * operator just drops files in <webroot>/downloads — no hand-hashing, and the
 * agent only fetches an artifact whose sha256 is non-empty (present + hashed).
 */
function loadManifest(): Manifest {
  const base = loadBaseManifest();
  const out: Manifest = JSON.parse(JSON.stringify(base)) as Manifest;
  for (const key of Object.keys(out)) {
    const comp = out[key];
    if (!comp || typeof comp === 'string' || !comp.urls) continue;
    comp.sha256 = comp.sha256 ?? {};
    for (const [platform, url] of Object.entries(comp.urls)) {
      const filename = url.split('/').pop() ?? '';
      if (!filename) continue;
      // Only override with a computed hash when the artifact is actually
      // hosted locally (present in the downloads dir). For remotely-hosted
      // artifacts (e.g. an rdio binary served straight off GitHub) there's no
      // local file, so KEEP the sha256 committed in node-versions.json rather
      // than wiping it to '' — otherwise the agent would treat it as "skip".
      const local = sha256OfDownload(filename);
      if (local) comp.sha256[platform] = local;
    }
  }
  return attachSignatures(out, loadSignatureDoc());
}

/**
 * Manifest keys holding a NON-RADIO agent binary, by node kind.
 *
 * Every agent's self-update code updates the component literally named
 * "agent", so each of these is remapped onto that name for its own kind — and
 * must be filtered OUT for every other kind, or a node would be offered a
 * binary for different hardware. Adding a kind means adding one line here and
 * nothing else.
 */
const PER_KIND_AGENTS: Record<string, string> = {
  pager: 'pager-agent',
  adsb: 'adsb-agent',
  poll: 'poll-agent',
};

/**
 * Tailor the manifest to a node's kind. A pager or ADS-B node gets its own
 * binary served as component "agent" and nothing else — neither runs
 * SDR-Trunk or rdio. Radio nodes get the manifest unchanged minus every
 * other kind's agent entry.
 *
 * That last filter is load-bearing: it used to skip only 'pager-agent' by
 * name, so an adsb node (which had no branch at all) fell through to the
 * radio manifest and would have self-updated itself INTO the radio agent.
 */
export function manifestForKind(full: Manifest, kind: string): Manifest {
  const ownKey = PER_KIND_AGENTS[kind];
  if (ownKey) {
    const out: Manifest = {};
    const own = full[ownKey];
    if (own) out['agent'] = own; // that kind's binary served as component "agent"
    return out;
  }
  const perKind = new Set(Object.values(PER_KIND_AGENTS));
  const out: Manifest = {};
  for (const [k, v] of Object.entries(full)) {
    if (perKind.has(k)) continue;
    out[k] = v;
  }
  return out;
}

// ---------------------------------------------------------------------------
// GET /api/node-updates/manifest — node-token authenticated.
// ---------------------------------------------------------------------------
nodeUpdatesRouter.get('/api/node-updates/manifest', async (c) => {
  const token = c.req.header('X-Node-Token');
  if (!token) return c.json({ error: 'missing node token' }, 401);
  const r = await resolveNodeToken(token);
  if (!r.ok) {
    // X-Node-Reason mirrors the ingest + WS paths: 'unknown' on a deleted node
    // row, 'role_lost' when the contributor role was pulled. An agent that
    // recognises these headers self-disables instead of silent 30s backoff.
    const header =
      r.reason === 'unknown_node' ? 'unknown' : r.reason === 'no_role' ? 'role_lost' : undefined;
    if (header) c.header('X-Node-Reason', header);
    if (r.reason === 'no_role') return c.json({ error: 'contributor role removed' }, 403);
    if (r.reason === 'unavailable') return c.json({ error: 'node registry unavailable' }, 503);
    return c.json({ error: 'unauthorized' }, 401);
  }
  try {
    // Fold the global auto-update switch into the manifest so the agent can
    // decide whether an AUTOMATIC (startup / 6h) update pass may apply; manual
    // update commands always apply regardless of this flag. A missing field is
    // treated as enabled on the agent side.
    const autoUpdate = await getAutoUpdate();
    return c.json({ ...manifestForKind(loadManifest(), r.kind), autoUpdate } as object);
  } catch (err) {
    log.error({ err }, 'Error loading node update manifest');
    return c.json({ error: 'manifest unavailable' }, 503);
  }
});

// ---------------------------------------------------------------------------
// GET /api/nodes/versions — staff (owner|dev).
// ---------------------------------------------------------------------------
nodeUpdatesRouter.get('/api/nodes/versions', requireRole(canManageNodes), (c) => {
  try {
    return c.json({
      manifest: loadManifest(),
      note: 'Published component versions. Nodes pull these from /api/node-updates/manifest.',
    });
  } catch (err) {
    log.error({ err }, 'Error loading node update manifest (staff)');
    return c.json({ error: 'manifest unavailable' }, 503);
  }
});
