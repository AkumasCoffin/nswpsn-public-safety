/**
 * "The Wire" — news & media API.
 *
 * ONE entity: articles (Markdown `body` + `slug`/`excerpt`, draft lifecycle,
 * series, up to 6 images + 2 videos). Media posts merged into articles in
 * migration 086 keeping their ids, so /api/wire/media[...] remain as READ
 * aliases for pre-merge pages and old share links. Tagging: units via
 * per-item wire_media, agencies, pin|region location, a single optional
 * linked incident, and view tracking. Storage is external:
 * images in Cloudflare Images, videos in R2 (phase 1.5) — see services/wire.ts.
 *
 * Auth model (post-moderation):
 *   - GET (feed/detail) — public, key-gated like every other read.
 *   - POST create / upload-url — requireRole(canFeedMedia)  (owner|media_feeder)
 *   - PUT/DELETE — author, or an admin override (canManageUsers)
 *   - POST :id/remove — requireRole(canModerateWire)        (owner|team_member)
 *   - POST :id/view — public
 */
import { Hono } from 'hono';
import type { Pool, PoolClient } from 'pg';
import { getPool } from '../db/pool.js';
import { log } from '../lib/log.js';
import { notifyStaff } from '../services/staffNotify.js';
import { config } from '../config.js';
import {
  requireRole,
  canFeedMedia,
  canModerateWire,
  canManageUsers,
  isOwner,
} from '../services/auth/roles.js';
import { rememberCallsigns, normaliseCallsign } from '../services/callsigns.js';
import { ffmpegAvailable } from '../services/videoTranscode.js';
import { wirePublic, autoTagsEnabled, setWireSetting } from '../services/wireSettings.js';
import { awardPostingTags, tagMap } from '../services/userTags.js';
import { diffSnapshots, mediaKeyOf, type EditSnapshot } from '../services/wireEdits.js';
import { avatarMap, displayNameMap } from '../services/wireComments.js';
import { RECOVERY_DAYS } from '../services/wirePurge.js';
import { shapeFleetVehicle } from './fleet.js';
import {
  createImageUploadUrl,
  deleteCfImage,
  r2Configured,
  createVideoUploadUrl,
  deleteUnreferencedR2Object,
  r2KeysInUse,
  R2_IMAGE_PREFIX,
  R2_VIDEO_PREFIX,
  r2PublicUrl,
  avatarUrl,
  ogImageUrl,
  MAX_VIDEO_BYTES,
  normaliseLicense,
  licenseLabel,
  slugify,
  viewerHash,
  shapeMedia,
  type WireMediaRow,
} from '../services/wire.js';

export const wireRouter = new Hono();

const DB_UNAVAILABLE = { error: 'database unavailable' } as const;

interface EntityCfg {
  table: 'articles';
  parentType: 'article';
  maxImages: number;
  maxVideos: number;
}
// The image cap is the old media-post cap, not the old article cap of 4:
// photo sets merged in with up to 6 images, and dropping the limit under
// existing content would make those posts uneditable.
const ARTICLE: EntityCfg = { table: 'articles', parentType: 'article', maxImages: 6, maxVideos: 2 };

// ---- tiny context helpers (mirrors incidents.ts) ---------------------------
function currentUserId(c: { get: (k: string) => unknown }): string | undefined {
  const v = c.get('userId');
  return typeof v === 'string' && v.length > 0 ? v : undefined;
}
function currentUserName(c: { get: (k: string) => unknown }): string | null {
  const v = c.get('userName');
  return typeof v === 'string' && v ? v : null;
}
function clientIp(c: { req: { header: (k: string) => string | undefined } }): string {
  const fwd = c.req.header('cf-connecting-ip') || c.req.header('x-forwarded-for') || '';
  return fwd.split(',')[0]?.trim() || 'unknown';
}

/**
 * Award the automatic badges after something is actually published.
 *
 * Gated on the wire_auto_tags setting so an owner can switch it off, and on
 * the post being visible — a draft is not a contribution, so it earns nothing
 * until it leaves the drafts pile. 'pending' counts: the author has submitted,
 * and whether a moderator gets to it before launch isn't their doing.
 *
 * Best-effort. A badge is never worth failing a publish over.
 */
async function maybeAwardPostingTags(pool: Pool, authorId: string, status: string): Promise<void> {
  try {
    if (status === 'draft' || status === 'removed' || status === 'rejected') return;
    if (!(await autoTagsEnabled(pool))) return;
    await awardPostingTags(pool, authorId);
  } catch (err) {
    log.warn({ err, authorId }, 'wire: auto tag award failed');
  }
}

/** Whether contributor posts require approval before publishing (staff toggle).
 * Defaults true (pre-moderation). */
async function wireApprovalRequired(pool: Pool): Promise<boolean> {
  try {
    const r = await pool.query<{ value: string }>(`SELECT value FROM app_settings WHERE key = 'wire_approval_required'`);
    return r.rowCount === 0 ? true : r.rows[0]!.value !== 'false';
  } catch {
    return true;
  }
}

// Soft launch: while the wire_public setting is off, The Wire is hidden behind a
// "coming soon" banner for the public. The people who BUILD it still need to
// see it, so contributors and moderators bypass the gate — canFeedMedia covers
// owner + wire:contributor + wire:manager, canModerateWire adds staff.
// This is enforced server-side; the frontend banner alone is cosmetic.
// An owner flips this from the staff panel at launch and the gate stops
// applying to anyone.
async function wireReadable(c: { get: (k: string) => unknown }): Promise<boolean> {
  // Owner-toggleable at runtime (app_settings.wire_public); falls back to the
  // WIRE_PUBLIC env var until the row exists. See services/wireSettings.ts.
  if (await wirePublic(await getPool())) return true;
  const uid = currentUserId(c);
  if (!uid) return false;
  return (await canFeedMedia(uid)) || (await canModerateWire(uid));
}

// ---- validation ------------------------------------------------------------

function cleanAgencies(raw: unknown): string[] {
  // Department names from the fleet taxonomy (e.g. "Fire and Rescue NSW
  // (FRNSW)") -- stored as given, deduped case-insensitively. Older posts
  // carry the previous slug format; they still render and just don't match
  // the new name-based filter.
  if (!Array.isArray(raw)) return [];
  const seen = new Set<string>();
  const out: string[] = [];
  for (const a of raw) {
    if (typeof a !== 'string') continue;
    const s = a.trim().slice(0, 120);
    if (!s || seen.has(s.toLowerCase())) continue;
    seen.add(s.toLowerCase());
    out.push(s);
    if (out.length >= 20) break;
  }
  return out;
}

interface LocationFields {
  location_type: 'pin' | 'region';
  region: string | null;
  lat: number | null;
  lng: number | null;
}
function cleanLocation(data: Record<string, unknown>): LocationFields {
  const type = data['location_type'] === 'region' ? 'region' : 'pin';
  const toNum = (v: unknown): number | null => {
    const n = typeof v === 'number' ? v : typeof v === 'string' && v.trim() ? Number(v) : NaN;
    return Number.isFinite(n) ? n : null;
  };
  // The area (region string) is kept for BOTH types: a dropped pin refines
  // the required State/LGA area, it doesn't replace it.
  const region = typeof data['region'] === 'string' ? (data['region'] as string).trim().slice(0, 120) || null : null;
  return { location_type: type, region, lat: toNum(data['lat']), lng: toNum(data['lng']) };
}

interface IncidentRef { source: string | null; source_id: string; title: string | null; }
/** Parse the linked-incident from a payload: prefer the {source,source_id,title}
 * logs-feed object; fall back to a legacy bare incident_id (a user_incident). */
function parseIncident(data: Record<string, unknown>): IncidentRef | null {
  const inc = data['incident'];
  if (inc && typeof inc === 'object') {
    const o = inc as Record<string, unknown>;
    const source_id = typeof o['source_id'] === 'string' ? o['source_id'].slice(0, 200) : '';
    if (source_id) {
      return {
        source: typeof o['source'] === 'string' ? o['source'].slice(0, 60) : null,
        source_id,
        title: typeof o['title'] === 'string' ? o['title'].slice(0, 300) : null,
      };
    }
  }
  if (typeof data['incident_id'] === 'string' && data['incident_id']) {
    return { source: 'user_incident', source_id: data['incident_id'], title: null };
  }
  return null;
}

interface MediaItem {
  kind: 'image' | 'video';
  cf_image_id: string | null;
  r2_key: string | null;
  poster_cf_image_id: string | null;
  poster_r2_key: string | null;
  hash: string | null;
  duration_seconds: number | null;
  is_cover: boolean;
  unit: string | null;
  width: number | null;
  height: number | null;
  bytes: number | null;
  /** Set only by carryProcessedMedia, for an item the post already had: the
   *  processing state to keep rather than deriving a fresh one. */
  process_state?: string | null;
}

/** Validate + normalise the media array. Returns items in display order plus
 * the distinct units to remember, or an { error } string for a 400. */
function validateMedia(raw: unknown, cfg: EntityCfg): { items: MediaItem[]; units: string[] } | { error: string } {
  const arr = Array.isArray(raw) ? raw : [];
  const images: MediaItem[] = [];
  const videos: MediaItem[] = [];
  const str = (v: unknown): string | null => (typeof v === 'string' && v.trim() ? v.trim() : null);
  const int = (v: unknown): number | null => {
    const n = typeof v === 'number' ? Math.trunc(v) : NaN;
    return Number.isFinite(n) ? n : null;
  };
  for (const m of arr) {
    if (!m || typeof m !== 'object') continue;
    const o = m as Record<string, unknown>;
    const kind = o['kind'] === 'video' ? 'video' : 'image';
    const item: MediaItem = {
      kind,
      cf_image_id: str(o['cf_image_id']),
      r2_key: str(o['r2_key']),
      poster_cf_image_id: str(o['poster_cf_image_id']),
      poster_r2_key: str(o['poster_r2_key']),
      hash: typeof o['hash'] === 'string' ? o['hash'].slice(0, 128) : null,
      duration_seconds: int(o['duration_seconds']),
      is_cover: o['is_cover'] === true,
      unit: normaliseCallsign(o['unit']) || null,
      width: int(o['width']),
      height: int(o['height']),
      bytes: int(o['bytes']),
    };
    if (kind === 'image') {
      if (!item.r2_key) return { error: 'each image needs an r2_key' };
      images.push(item);
    } else {
      if (!item.r2_key) return { error: 'each video needs an r2_key' };
      item.is_cover = false; // videos are never the cover
      videos.push(item);
    }
  }
  if (images.length > cfg.maxImages) return { error: `at most ${cfg.maxImages} images` };
  if (videos.length > cfg.maxVideos) return { error: `at most ${cfg.maxVideos} videos` };

  // Exactly one cover among images (articles need it; harmless for posts).
  if (images.length > 0) {
    let coverIdx = images.findIndex((i) => i.is_cover);
    if (coverIdx < 0) coverIdx = 0;
    images.forEach((i, idx) => (i.is_cover = idx === coverIdx));
  }

  const items = [...images, ...videos];
  const units = [...new Set(items.map((i) => i.unit).filter((u): u is string => !!u))];
  return { items, units };
}

/**
 * Carry across what the composer doesn't send back on an edit.
 *
 * A PUT replaces a post's wire_media rows wholesale, so everything the server
 * derived rather than received was being thrown away: a video that had already
 * been through ffmpeg went back to 'pending' and was re-encoded (another
 * generation of quality, another burned-in watermark) on every typo fix, and
 * its poster, width, height and duration vanished with it — permanently if
 * ffmpeg wasn't available to cut a new one.
 *
 * Matched on r2_key, which IS the identity of a stored object: the same key
 * means the same media, whatever else the body changed around it. A clip still
 * mid-transcode goes back in as 'pending' rather than 'processing' — the worker
 * that holds it will find its row gone and discard its output (see
 * services/videoProcessor.ts), so the queue has to pick the clip up again.
 */
function carryProcessedMedia(items: MediaItem[], existing: readonly WireMediaRow[]): void {
  const byKey = new Map<string, WireMediaRow>();
  for (const row of existing) if (row.r2_key) byKey.set(row.r2_key, row);
  for (const m of items) {
    const was = m.r2_key ? byKey.get(m.r2_key) : undefined;
    if (!was) continue;
    m.process_state = was.process_state === 'processing' ? 'pending' : (was.process_state ?? null);
    m.poster_r2_key = m.poster_r2_key ?? was.poster_r2_key;
    m.poster_cf_image_id = m.poster_cf_image_id ?? was.poster_cf_image_id;
    m.width = m.width ?? was.width;
    m.height = m.height ?? was.height;
    m.duration_seconds = m.duration_seconds ?? was.duration_seconds;
    m.hash = m.hash ?? was.hash ?? null;
  }
}

/**
 * Vet the storage keys a post is ADDING.
 *
 * Keys come off the request body, and every published object's key is readable
 * from its public URL — so without this an author could attach someone else's
 * photo, video, avatar or watermark to a post of their own, and dropping it
 * again in a later edit would delete that object out of the shared bucket. A
 * new key has to be one of our own presigned paths with nothing else pointing
 * at it; keys the post already has are left alone so old posts stay editable.
 */
async function rejectForeignMedia(
  pool: Pool,
  items: MediaItem[],
  had: readonly string[],
  ownerId: string,
): Promise<string | null> {
  const existing = new Set(had);
  const added: string[] = [];
  for (const m of items) {
    const checks: Array<[string | null, string]> = [
      [m.r2_key, m.kind === 'video' ? R2_VIDEO_PREFIX : R2_IMAGE_PREFIX],
      // A poster is an image whichever kind of item it belongs to.
      [m.poster_r2_key, R2_IMAGE_PREFIX],
    ];
    for (const [key, prefix] of checks) {
      if (!key || existing.has(key)) continue;
      if (!key.startsWith(prefix)) return 'that file was not uploaded through this page';
      added.push(key);
    }
  }
  if (added.length === 0) return null;
  const taken = await r2KeysInUse(pool, added, ownerId);
  return taken.length > 0 ? 'one of those files belongs to someone else' : null;
}

async function insertMediaRows(client: PoolClient, cfg: EntityCfg, parentId: string, items: MediaItem[]): Promise<void> {
  for (let i = 0; i < items.length; i++) {
    const m = items[i]!;
    await client.query(
      `INSERT INTO wire_media
         (parent_type, parent_id, kind, cf_image_id, r2_key, poster_cf_image_id, poster_r2_key,
          duration_seconds, is_cover, unit, sort_order, width, height, bytes, hash, process_state)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
      [cfg.parentType, parentId, m.kind, m.cf_image_id, m.r2_key, m.poster_cf_image_id, m.poster_r2_key,
        m.duration_seconds, m.is_cover, m.unit, i, m.width, m.height, m.bytes, m.hash,
        // Videos queue for the ffmpeg pass (watermark + bitrate normalisation +
        // metadata strip + poster). Images are already optimised client-side,
        // and if ffmpeg isn't available the clip is simply served as uploaded.
        // An item the post already had keeps the state it had reached.
        m.process_state !== undefined
          ? m.process_state
          : m.kind === 'video' && ffmpegAvailable() ? 'pending' : null],
    );
  }
}

/** Returns an image hash from `items` that already belongs to ANOTHER active
 * post (any author), or null if all images are new. Prevents the same image
 * being posted to The Wire more than once. "Active" excludes removed / rejected
 * / taken-down posts (whose images are effectively retracted and may be reused).
 * `excludeId` is the post being edited — its own images don't count as dupes. */
async function findDuplicateImageHash(pool: Pool, items: MediaItem[], excludeId: string | null): Promise<string | null> {
  const hashes = [...new Set(items.filter((m) => m.kind === 'image' && m.hash).map((m) => m.hash as string))];
  if (hashes.length === 0) return null;
  const ex = excludeId ?? '';
  const r = await pool.query<{ hash: string }>(
    `SELECT wm.hash FROM wire_media wm
        JOIN articles a ON wm.parent_id = a.id
       WHERE wm.parent_type='article' AND wm.kind='image'
         AND wm.hash = ANY($1::text[]) AND wm.parent_id <> $2
         AND a.taken_down_at IS NULL AND a.status NOT IN ('removed','rejected')
       LIMIT 1`,
    [hashes, ex],
  );
  return r.rows[0]?.hash ?? null;
}

const DUPLICATE_IMAGE_MSG = 'One or more of these images has already been posted to The Wire. Each image can only be posted once.';

// Max co-authors creditable on one post.
const MAX_CO_AUTHORS = 6;

// Article series: a lead plus at most this many follow-up parts.
const MAX_SERIES_PARTS = 5;

/**
 * Validate a requested parent for an article, returning the id to store or an
 * { error } to reject with. A series is deliberately ONE level deep:
 *   - the parent must exist and must itself be a lead (no nesting/chains)
 *   - an article can't be its own parent
 *   - the lead can't already hold MAX_SERIES_PARTS
 * `selfId` is set when editing, so a post doesn't count itself.
 */
async function resolveSeriesParent(
  pool: Pool,
  raw: unknown,
  selfId: string | null,
  viewer?: { uid: string | null; isAdmin: boolean },
): Promise<{ parentId: string | null } | { error: string }> {
  const parentId = typeof raw === 'string' && raw.trim() ? raw.trim() : null;
  if (!parentId) return { parentId: null };
  if (selfId && parentId === selfId) return { error: 'an article cannot be part of itself' };

  const r = await pool.query<{ id: string; parent_article_id: string | null; status: string; author_id: string; taken_down_at: unknown }>(
    'SELECT id, parent_article_id, status, author_id, taken_down_at FROM articles WHERE id = $1 OR slug = $1',
    [parentId],
  );
  const parent = r.rows[0];
  if (!parent) return { error: 'the article you selected does not exist' };
  // Match what article-leads offers: only YOUR OWN articles (a series is one
  // author's continuing coverage). Admins may attach to any lead. Without
  // this, a guessed id could attach a part to someone else's series.
  if (viewer) {
    const mine = !!viewer.uid && parent.author_id === viewer.uid;
    if (!mine && !viewer.isAdmin) {
      return { error: 'you can only attach a follow-up to your own articles' };
    }
  }
  if (parent.parent_article_id) {
    return { error: 'that article is already part of a series — attach to the lead article instead' };
  }
  if (selfId && parent.id === selfId) return { error: 'an article cannot be part of itself' };

  // An article that already HAS parts can't become a part itself.
  if (selfId) {
    const kids = await pool.query<{ n: string }>(
      'SELECT COUNT(*)::int AS n FROM articles WHERE parent_article_id = $1',
      [selfId],
    );
    if (Number(kids.rows[0]?.n ?? 0) > 0) {
      return { error: 'this article already leads a series, so it cannot become part of another' };
    }
  }

  const cnt = await pool.query<{ n: string }>(
    `SELECT COUNT(*)::int AS n FROM articles
      WHERE parent_article_id = $1 AND ($2::text IS NULL OR id <> $2)`,
    [parent.id, selfId],
  );
  if (Number(cnt.rows[0]?.n ?? 0) >= MAX_SERIES_PARTS) {
    return { error: `a series can have at most ${MAX_SERIES_PARTS} follow-up parts` };
  }
  return { parentId: parent.id };
}

/** The other articles in this article's series, oldest first. */
async function seriesFor(
  pool: Pool,
  row: { id: string; parent_article_id: string | null },
): Promise<{ leadId: string; parts: Record<string, unknown>[] } | null> {
  const leadId = row.parent_article_id ?? row.id;
  const r = await pool.query(
    `SELECT id, slug, title, published_at, created_at, status, parent_article_id
       FROM articles
      WHERE (id = $1 OR parent_article_id = $1)
        AND status = 'published' AND taken_down_at IS NULL AND deleted_at IS NULL
      ORDER BY parent_article_id NULLS FIRST, published_at ASC NULLS LAST, created_at ASC`,
    [leadId],
  );
  if (r.rows.length <= 1) return null; // not a series
  return {
    leadId,
    parts: r.rows.map((p, i) => ({
      id: p.id,
      slug: p.slug,
      title: p.title,
      is_lead: !p.parent_article_id,
      part: i, // 0 = lead, then 1..n
      published_at: isoOrNull(p.published_at ?? p.created_at),
    })),
  };
}

/**
 * Validate + canonicalise the client-supplied co-authors into a stored
 * [{id, name}] array. Only real media_feeder contributors may be credited, the
 * author themselves is dropped, ids are deduped and capped, and the display
 * NAME is taken from the server (user_profiles), never trusted from the client.
 * Unknown / non-contributor ids are silently dropped (credit-only, so a stray
 * id is harmless — no need to 400 the whole save).
 */
async function cleanCoAuthors(pool: Pool, raw: unknown, authorId: string): Promise<{ id: string; name: string | null }[]> {
  const arr = Array.isArray(raw) ? raw : [];
  const ids: string[] = [];
  for (const v of arr) {
    const id = typeof v === 'string' ? v : (v && typeof v === 'object' ? (v as Record<string, unknown>)['id'] : null);
    if (typeof id === 'string' && id && id !== authorId && !ids.includes(id)) ids.push(id);
    if (ids.length >= MAX_CO_AUTHORS) break;
  }
  if (ids.length === 0) return [];
  // Keep only ids that actually hold the media_feeder (or owner) role, and pull
  // their canonical display name from user_profiles.
  const r = await pool.query<{ user_id: string; display_name: string | null }>(
    `SELECT DISTINCT ur.user_id, up.display_name
       FROM user_roles ur
       LEFT JOIN user_profiles up ON up.user_id = ur.user_id
      WHERE ur.user_id = ANY($1::text[]) AND ur.role IN ('wire:contributor','wire:manager','media_feeder','owner')`,
    [ids],
  );
  const byId = new Map(r.rows.map((row) => [row.user_id, row.display_name] as const));
  // Preserve the client's order, keeping only validated contributors.
  return ids.filter((id) => byId.has(id)).map((id) => ({ id, name: byId.get(id) ?? null }));
}

/**
 * Comment + like counts for a batch of posts, and whether the CALLER liked each
 * one. Two grouped queries rather than per-row lookups, so the feed stays a
 * fixed number of round-trips regardless of page size.
 */
async function engagementFor(
  pool: Pool,
  parentType: string,
  ids: string[],
  viewerId?: string,
): Promise<Map<string, { comments: number; likes: number; liked: boolean }>> {
  const map = new Map<string, { comments: number; likes: number; liked: boolean }>();
  if (ids.length === 0) return map;
  const get = (id: string) => {
    let v = map.get(id);
    if (!v) { v = { comments: 0, likes: 0, liked: false }; map.set(id, v); }
    return v;
  };
  try {
    const [cq, lq] = await Promise.all([
      pool.query<{ parent_id: string; n: string }>(
        `SELECT parent_id, COUNT(*)::int AS n FROM wire_comments
          WHERE parent_type = $1 AND parent_id = ANY($2::text[]) AND deleted_at IS NULL
          GROUP BY parent_id`,
        [parentType, ids],
      ),
      pool.query<{ parent_id: string; n: string; mine: boolean }>(
        `SELECT parent_id, COUNT(*)::int AS n,
                BOOL_OR(user_id = $3) AS mine
           FROM wire_likes
          WHERE parent_type = $1 AND parent_id = ANY($2::text[])
          GROUP BY parent_id`,
        [parentType, ids, viewerId ?? ''],
      ),
    ]);
    for (const row of cq.rows) get(row.parent_id).comments = Number(row.n) || 0;
    for (const row of lq.rows) {
      const v = get(row.parent_id);
      v.likes = Number(row.n) || 0;
      v.liked = !!viewerId && row.mine === true;
    }
  } catch (err) {
    // Engagement is decoration — never fail a feed/detail read over it.
    log.debug({ err, parentType }, 'wire: engagement counts failed');
  }
  return map;
}

/**
 * Fold author avatar URLs onto a shaped post (author + credited co-authors), so
 * the feed and detail can show a pfp beside each name without a second request.
 */
function withAvatars(
  shaped: Record<string, unknown>,
  avatars: Map<string, string>,
  tags?: Map<string, Array<Record<string, unknown>>>,
  names?: Map<string, string>,
): Record<string, unknown> {
  const a = shaped['author'] as { id?: string } | undefined;
  if (a?.id) {
    (a as Record<string, unknown>)['avatar_url'] = avatars.get(a.id) ?? null;
    // Badges ride along with the avatar because they render in the same place
    // — the byline chip — and are fetched from the same id set.
    if (tags) (a as Record<string, unknown>)['tags'] = tags.get(a.id) ?? [];
    // The CURRENT chosen username outranks the name stored at write time
    // (stale after renames; Discord-named on rows from before the fix).
    const live = names?.get(a.id);
    if (live) (a as Record<string, unknown>)['name'] = live;
  }
  const cos = shaped['co_authors'];
  if (Array.isArray(cos)) {
    for (const co of cos as Record<string, unknown>[]) {
      const id = typeof co?.['id'] === 'string' ? (co['id'] as string) : null;
      if (id) {
        co['avatar_url'] = avatars.get(id) ?? null;
        if (tags) co['tags'] = tags.get(id) ?? [];
        const live = names?.get(id);
        if (live) co['name'] = live;
      }
    }
  }
  return shaped;
}

/** Every user id credited across a set of rows (author + co-authors). */
function creditedIds(rows: { author_id?: string; co_authors?: unknown }[]): string[] {
  const out: string[] = [];
  for (const r of rows) {
    if (r.author_id) out.push(r.author_id);
    if (Array.isArray(r.co_authors)) {
      for (const co of r.co_authors as { id?: string }[]) if (co?.id) out.push(co.id);
    }
  }
  return out;
}

/** Fold engagement counts onto an already-shaped post object. */
function withEngagement(
  shaped: Record<string, unknown>,
  e?: { comments: number; likes: number; liked: boolean },
): Record<string, unknown> {
  shaped['comment_count'] = e?.comments ?? 0;
  shaped['like_count'] = e?.likes ?? 0;
  shaped['liked_by_me'] = e?.liked ?? false;
  return shaped;
}

/** Fetch wire_media for a set of parents, grouped by parent_id (avoids N+1). */
async function fetchMediaFor(pool: Pool, parentType: string, ids: string[]): Promise<Map<string, WireMediaRow[]>> {
  const map = new Map<string, WireMediaRow[]>();
  if (ids.length === 0) return map;
  const r = await pool.query<WireMediaRow>(
    `SELECT * FROM wire_media WHERE parent_type = $1 AND parent_id = ANY($2::text[]) ORDER BY sort_order`,
    [parentType, ids],
  );
  for (const row of r.rows) {
    const list = map.get(row.parent_id) ?? [];
    list.push(row);
    map.set(row.parent_id, list);
  }
  return map;
}

/**
 * Record an edit against a post — but ONLY if it was already public.
 *
 * Editing a draft, a pending submission or a rejected post changes nothing a
 * reader has seen, so there's nothing to disclose and nothing is written. That
 * also means the first publish never appears as a "change".
 *
 * Best-effort: a failure here logs and moves on. The edit itself is already
 * committed, and losing a history row is not a reason to hand the contributor
 * a 500 for a save that actually succeeded.
 */
async function recordEdit(
  pool: Pool,
  parentType: 'media_post' | 'article',
  parentId: string,
  previousStatus: string,
  editorId: string,
  editorName: string | null,
  before: EditSnapshot,
  after: EditSnapshot,
): Promise<void> {
  if (previousStatus !== 'published') return;
  try {
    const changes = diffSnapshots(before, after);
    // A save that changed nothing isn't an edit.
    if (changes.length === 0) return;
    await pool.query(
      `INSERT INTO wire_edits (parent_type, parent_id, editor_id, editor_name, changes)
       VALUES ($1,$2,$3,$4,$5::jsonb)`,
      [parentType, parentId, editorId, editorName, JSON.stringify(changes)],
    );
  } catch (err) {
    log.warn({ err, parentType, parentId }, 'wire: failed to record edit');
  }
}

/** How many post-publication edits this item has. 0 hides the Changes button. */
async function editCountFor(pool: Pool, parentType: string, parentId: string): Promise<number> {
  try {
    const r = await pool.query<{ n: number }>(
      'SELECT COUNT(*)::int AS n FROM wire_edits WHERE parent_type = $1 AND parent_id = $2',
      [parentType, parentId],
    );
    return r.rows[0]?.n ?? 0;
  } catch {
    return 0;
  }
}

function deriveUnits(media: WireMediaRow[]): string[] {
  return [...new Set(media.map((m) => m.unit).filter((u): u is string => !!u))];
}

// ---- response shaping ------------------------------------------------------

function isoOrNull(v: unknown): string | null {
  if (v instanceof Date) return v.toISOString();
  return typeof v === 'string' ? v : null;
}

/* eslint-disable @typescript-eslint/no-explicit-any */
function shapeArticle(row: any, media: WireMediaRow[], includeKeys = false): Record<string, unknown> {
  const shaped = media.map((m) => shapeMedia(m, includeKeys));
  const cover = shaped.find((m) => m['is_cover']) ?? shaped.find((m) => m['kind'] === 'image') ?? null;
  return {
    id: row.id,
    kind: 'article',
    title: row.title,
    slug: row.slug,
    excerpt: row.excerpt,
    body: row.body,
    location: { type: row.location_type, region: row.region, lat: row.lat, lng: row.lng },
    agencies: row.agencies ?? [],
    incident_id: row.incident_id,
    incident: row.incident || (row.incident_id ? { source: 'user_incident', source_id: row.incident_id, title: null } : null),
    units: deriveUnits(media),
    watermark: row.watermark === true,
    parent_article_id: row.parent_article_id ?? null,
    series_parts: Number(row.series_parts) || 0,
    license: row.license || 'credit',
    license_label: licenseLabel(row.license || 'credit'),
    credit: row.credit || null,
    views: Number(row.views) || 0,
    status: row.status,
    review_note: row.review_note ?? null,
    edit_count: Number(row.edit_count) || 0,
    author: { id: row.author_id, name: row.author_name },
    co_authors: Array.isArray(row.co_authors) ? row.co_authors : [],
    media: shaped,
    cover,
    deleted_at: isoOrNull(row.deleted_at),
    delete_after: row.deleted_at instanceof Date
      ? new Date(row.deleted_at.getTime() + RECOVERY_DAYS * 86_400_000).toISOString()
      : null,
    published_at: isoOrNull(row.published_at),
    created_at: isoOrNull(row.created_at),
    updated_at: isoOrNull(row.updated_at),
  };
}
/* eslint-enable @typescript-eslint/no-explicit-any */

// ---- slug uniqueness -------------------------------------------------------
async function uniqueSlug(pool: Pool, title: string, excludeId?: string): Promise<string> {
  const base = slugify(title);
  for (let attempt = 0; attempt < 50; attempt++) {
    const candidate = attempt === 0 ? base : `${base}-${attempt + 1}`;
    const r = await pool.query<{ id: string }>('SELECT id FROM articles WHERE slug = $1', [candidate]);
    if (r.rowCount === 0 || (excludeId && r.rows[0]?.id === excludeId)) return candidate;
  }
  return `${base}-${Date.now().toString(36)}`;
}

// ===========================================================================
// UPLOAD URLS
// ===========================================================================

wireRouter.post('/api/wire/upload-url', requireRole(canFeedMedia), async (c) => {
  // Images now go to R2 (same bucket as video). The browser optimises the
  // photo (downscale + WebP, which also strips GPS) and PUTs it to uploadURL.
  if (!r2Configured()) return c.json({ error: 'image uploads not configured' }, 503);
  const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  const hash = typeof body['hash'] === 'string' ? body['hash'].slice(0, 128) : null;
  // Each image can only be posted to The Wire once. Tell the client early if this
  // image already belongs to another active post so it can reject it up front
  // (the create/edit handlers enforce the same rule authoritatively). Scope +
  // exclusion match findDuplicateImageHash: skip removed/rejected/taken-down
  // posts, and the post being edited (exclude_id).
  if (hash) {
    const pool = await getPool();
    if (pool) {
      const excludeId = typeof body['exclude_id'] === 'string' ? body['exclude_id'] : '';
      const dup = await pool.query<{ x: number }>(
        `SELECT 1 AS x FROM wire_media wm
           JOIN articles a ON wm.parent_id = a.id
          WHERE wm.parent_type='article' AND wm.kind='image' AND wm.hash=$1 AND wm.parent_id<>$2
            AND a.taken_down_at IS NULL AND a.status NOT IN ('removed','rejected')
         LIMIT 1`, [hash, excludeId]);
      if (dup.rows.length) return c.json({ alreadyPosted: true, hash });
    }
  }
  const up = await createImageUploadUrl();
  if (!up) return c.json({ error: 'could not create upload url' }, 503);
  return c.json({ uploadURL: up.uploadURL, key: up.key, publicUrl: up.publicUrl, hash });
});

// Contributor search for the co-author picker. Only a media_feeder may search,
// and it only returns OTHER media_feeder/owner contributors (by display name),
// so you can't enumerate the whole user base — just fellow Wire contributors.
wireRouter.get('/api/wire/contributors', requireRole(canFeedMedia), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const me = currentUserId(c);
  const q = (new URL(c.req.url).searchParams.get('q') || '').trim();
  if (q.length < 2) return c.json({ contributors: [] });
  try {
    const r = await pool.query<{ user_id: string; display_name: string | null; avatar_key: string | null; discord_avatar_url: string | null }>(
      `SELECT DISTINCT ur.user_id, up.display_name, up.avatar_key, up.discord_avatar_url
         FROM user_roles ur
         JOIN user_profiles up ON up.user_id = ur.user_id
        WHERE ur.role IN ('wire:contributor','wire:manager','media_feeder','owner')
          AND ur.user_id <> $1
          AND up.display_name IS NOT NULL
          AND up.display_name ILIKE $2
        ORDER BY up.display_name
        LIMIT 15`,
      [me ?? '', `%${q}%`],
    );
    const contributors = r.rows.map((row) => ({
      id: row.user_id,
      name: row.display_name,
      avatar_url: avatarUrl(row.avatar_key, row.discord_avatar_url),
    }));
    return c.json({ contributors });
  } catch (err) {
    log.error({ err }, 'wire: contributor search failed');
    return c.json({ error: 'search failed' }, 500);
  }
});

wireRouter.post('/api/wire/video-upload-url', requireRole(canFeedMedia), async (c) => {
  if (!r2Configured()) return c.json({ error: 'video uploads not configured' }, 503);
  const body = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  const size = Number(body['size']) || 0;
  if (size <= 0) return c.json({ error: 'size (bytes) is required' }, 400);
  if (size > MAX_VIDEO_BYTES) return c.json({ error: 'video too large (50MB max)' }, 413);
  const up = await createVideoUploadUrl(size);
  if (!up) return c.json({ error: 'could not create upload url' }, 503);
  // Browser must PUT with Content-Type: video/mp4 (it's part of the signature).
  return c.json({ ...up, maxBytes: MAX_VIDEO_BYTES });
});

// ===========================================================================
// MEDIA POSTS
// ===========================================================================

// Canonical public site origin (the static frontend behind Cloudflare). Used
// to build the canonical share URL that the OG tags point back to.
const SITE_BASE = 'https://ausaware.forcequit.xyz';

// Public Open Graph metadata for link unfurls. The Cloudflare Worker on
// ausaware.forcequit.xyz/wire* calls this to inject per-post OG/Twitter tags for
// social crawlers (Discord, X, Facebook…), which don't run JS and so never see
// the client-rendered detail. Only PUBLISHED, non-taken-down posts, and only
// once the Wire itself is public — during soft launch everything stays private,
// so embeds stay dark too. No API key required (crawlers can't send one), but
// nothing sensitive is exposed: title, a short description, the cover image, and
// the canonical URL of already-public content.
wireRouter.get('/api/wire/og/:type/:key', async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  if (!(await wirePublic(pool))) return c.json({ error: 'not found' }, 404);
  const type = c.req.param('type');
  const key = c.req.param('key');
  try {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    let row: any = null;
    let parentType: 'media_post' | 'article';
    let canonical = '';
    if (type === 'media' || type === 'post' || type === 'article' || type === 'articles') {
      // media/post are the pre-merge names: those rows became articles in
      // 086 keeping their ids, so every old share link still unfurls.
      const r = await pool.query('SELECT * FROM articles WHERE slug = $1 OR id = $1', [key]);
      row = r.rows[0];
      parentType = 'article';
      if (row) canonical = `${SITE_BASE}/wire?article=${encodeURIComponent(row.slug)}`;
    } else {
      return c.json({ error: 'not found' }, 404);
    }
    if (!row || row.status !== 'published' || row.taken_down_at || row.deleted_at) {
      return c.json({ error: 'not found' }, 404);
    }
    const mediaMap = await fetchMediaFor(pool, parentType, [row.id]);
    const shaped = (mediaMap.get(row.id) ?? []).map((m) => shapeMedia(m)); // public: no keys
    const cover =
      shaped.find((m) => m['is_cover']) ??
      shaped.find((m) => m['kind'] === 'image') ??
      shaped[0] ??
      null;
    const rawImage = cover ? ((cover['url'] as string) || (cover['poster_url'] as string) || null) : null;
    const image = ogImageUrl(rawImage);
    const rawDesc = row.excerpt || row.body || '';
    const description = String(rawDesc).replace(/\s+/g, ' ').trim().slice(0, 200);
    return c.json({
      og: {
        type: parentType === 'article' ? 'article' : 'website',
        title: row.title || 'The Wire',
        description:
          description ||
          'Independent photos & video from NSW emergency-services contributors.',
        image: image || null,
        url: canonical,
        site_name: 'AusAware — The Wire',
        author: row.author_name || null,
      },
    });
  } catch (err) {
    log.error({ err, type, key }, 'wire: og lookup failed');
    return c.json({ error: 'not found' }, 404);
  }
});

// Pre-merge pages (and anything holding an old link) read the feed at
// /api/wire/media with a {posts} key; same rows, different envelope.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
const legacyMediaPath = (c: any): boolean => String(c.req.path || '').includes('/wire/media');

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const listArticlesHandler = async (c: any) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  if (!(await wireReadable(c))) {
    return c.json(legacyMediaPath(c) ? { posts: [], visible: false } : { articles: [], visible: false });
  }
  try {
    const url = new URL(c.req.url);
    const mine = url.searchParams.get('mine') === '1';
    const uid = currentUserId(c);
    const agency = url.searchParams.get('agency');
    const region = url.searchParams.get('region');
    const q = (url.searchParams.get('q') || '').trim();
    const limit = Math.max(1, Math.min(100, Number(url.searchParams.get('limit') ?? 48) || 48));
    const offset = Math.max(0, Number(url.searchParams.get('offset') ?? 0) || 0);

    const vals: unknown[] = [];
    const where: string[] = [];
    // ?deleted=1 (with mine) lists the author's posts awaiting purge — the
    // profile's Pending-deletion area. Everything else excludes them. It needs
    // the uid: without one the request falls through to the public branch,
    // which would then have listed every author's soft-deleted posts.
    const wantDeleted = mine && !!uid && url.searchParams.get('deleted') === '1';
    where.push(wantDeleted ? 'a.deleted_at IS NOT NULL' : 'a.deleted_at IS NULL');
    if (mine && uid) {
      // Author's own posts — including pending/rejected/draft — but NOT content
      // a moderator removed or that was taken down (DMCA); that's retracted.
      vals.push(uid);
      where.push(`author_id = $${vals.length} AND status <> 'removed' AND taken_down_at IS NULL`);
    }
    else {
      where.push(`status = 'published' AND taken_down_at IS NULL`);
      // Series parts are reachable from their lead article, not the feed — so a
      // multi-day event occupies one slot instead of five.
      where.push(`a.parent_article_id IS NULL`);
      // Public "posts by this contributor" — as author OR credited co-author.
      const author = new URL(c.req.url).searchParams.get('author');
      if (author) {
        vals.push(author); const p = vals.length;
        vals.push(JSON.stringify([{ id: author }]));
        where.push(`(author_id = $${p} OR co_authors @> $${vals.length}::jsonb)`);
      }
    }
    if (q) { vals.push(`%${q}%`); where.push(`(title ILIKE $${vals.length} OR excerpt ILIKE $${vals.length} OR body ILIKE $${vals.length})`); }
    // Comma-separated multi-select: match posts tagged with ANY chosen agency.
    const agencies = (agency || '').split(',').map((x) => x.trim()).filter(Boolean).slice(0, 20);
    if (agencies.length) { vals.push(agencies); where.push(`agencies ?| $${vals.length}::text[]`); }
    if (region) { vals.push(region); where.push(`region = $${vals.length}`); }
    // Australia-wide location filters against the stored combined region
    // string ("NSW — Penrith — Emu Plains"). Legacy rows are a bare NSW
    // LGA name with no separator, so the NSW tab claims them too.
    const stateParam = (url.searchParams.get('state') || '').trim().toUpperCase();
    if (/^(NSW|VIC|QLD|WA|SA|TAS|ACT|NT)$/.test(stateParam)) {
      vals.push(`${stateParam} — %`);
      const legacyNsw = stateParam === 'NSW' ? ` OR (region IS NOT NULL AND region NOT LIKE '% — %')` : '';
      where.push(`(region LIKE $${vals.length}${legacyNsw})`);
    }
    // Multi-select LGAs (comma-separated): the region string matches when
    // ANY chosen LGA is its middle segment (or the whole legacy value).
    const lgaList = (url.searchParams.get('lga') || '').split(',').map((x) => x.trim()).filter(Boolean).slice(0, 30);
    if (lgaList.length) {
      vals.push(lgaList.map((l) => `% — ${l} — %`), lgaList.map((l) => `% — ${l}`), lgaList);
      where.push(`(region ILIKE ANY($${vals.length - 2}::text[]) OR region ILIKE ANY($${vals.length - 1}::text[]) OR region ILIKE ANY($${vals.length}::text[]))`);
    }
    // Per-item unit tag filter (came from the media feed; kept in the merge).
    const unit = normaliseCallsign(url.searchParams.get('unit') || '') || null;
    if (unit) {
      vals.push(unit);
      where.push(`EXISTS (SELECT 1 FROM wire_media wm WHERE wm.parent_type='article' AND wm.parent_id = a.id AND wm.unit = $${vals.length})`);
    }
    vals.push(limit, offset);
    const order = mine ? 'updated_at DESC' : 'published_at DESC NULLS LAST';
    const r = await pool.query(
      `SELECT a.*,
              (SELECT COUNT(*)::int FROM articles k
                WHERE k.parent_article_id = a.id AND k.status = 'published' AND k.taken_down_at IS NULL AND k.deleted_at IS NULL
              ) AS series_parts
         FROM articles a WHERE ${where.join(' AND ')} ORDER BY ${order} LIMIT $${vals.length - 1} OFFSET $${vals.length}`,
      vals,
    );
    const ids = r.rows.map((row) => row.id);
    const mediaMap = await fetchMediaFor(pool, 'article', ids);
    const engA = await engagementFor(pool, 'article', ids, currentUserId(c));
    const creditIdsA = creditedIds(r.rows);
    const [avatarsA, authorTagsA, namesA] = await Promise.all([avatarMap(pool, creditIdsA), tagMap(pool, creditIdsA), displayNameMap(pool, creditIdsA)]);
    const articles = r.rows.map((row) =>
      withAvatars(withEngagement(shapeArticle(row, mediaMap.get(row.id) ?? []), engA.get(row.id)), avatarsA, authorTagsA, namesA));
    return c.json(legacyMediaPath(c) ? { posts: articles } : { articles });
  } catch (err) {
    log.error({ err }, 'wire: list articles failed');
    return c.json({ error: 'failed to list articles' }, 500);
  }
};
wireRouter.get('/api/wire/articles', listArticlesHandler);
wireRouter.get('/api/wire/media', listArticlesHandler);

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const getArticleHandler = async (c: any) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  if (!(await wireReadable(c))) return c.json({ error: 'not found' }, 404);
  const slug = c.req.param('slug') ?? c.req.param('id');
  try {
    // Accept a slug (public URLs) OR an id (the compose edit link uses the id).
    const r = await pool.query('SELECT * FROM articles WHERE slug = $1 OR id = $1', [slug]);
    if (r.rowCount === 0) return c.json({ error: 'not found' }, 404);
    const row = r.rows[0];
    const uid = currentUserId(c);
    const isAuthor = uid && row.author_id === uid;
    const isAdmin = !!(uid && (await canManageUsers(uid)));
    if (row.taken_down_at && !isAuthor && !isAdmin) {
      return c.json({ tombstone: { type: 'article', taken_down_at: isoOrNull(row.taken_down_at) } });
    }
    if ((row.status !== 'published' || row.deleted_at) && !isAuthor && !isAdmin) {
      return c.json({ error: 'not found' }, 404);
    }
    const mediaMap = await fetchMediaFor(pool, 'article', [row.id]);
    row.edit_count = await editCountFor(pool, 'article', row.id);
    // Author/admin get storage keys + hash so the compose editor can round-trip.
    const engA = await engagementFor(pool, 'article', [row.id], uid);
    const creditIdsA = creditedIds([row]);
    const [avatarsA, authorTagsA, namesA] = await Promise.all([avatarMap(pool, creditIdsA), tagMap(pool, creditIdsA), displayNameMap(pool, creditIdsA)]);
    const shapedA = withAvatars(
      withEngagement(shapeArticle(row, mediaMap.get(row.id) ?? [], !!(isAuthor || isAdmin)), engA.get(row.id)),
      avatarsA,
      authorTagsA,
      namesA,
    );
    // Series context: every published part (including the lead), oldest first,
    // so the page can show "Part 2 of 4" and link the rest.
    shapedA['series'] = await seriesFor(pool, row);
    if (legacyMediaPath(c)) {
      // Pre-merge pages read {post} with a `caption`; the body carries it.
      return c.json({ post: { ...shapedA, caption: String(row.body || row.excerpt || '') } });
    }
    return c.json({ article: shapedA });
  } catch (err) {
    log.error({ err, slug }, 'wire: get article failed');
    return c.json({ error: 'failed to fetch article' }, 500);
  }
};
wireRouter.get('/api/wire/articles/:slug', getArticleHandler);
wireRouter.get('/api/wire/media/:id', getArticleHandler);

/**
 * Lead articles this contributor could attach a follow-up to. Only leads with
 * room left are offered, so the composer can't present a choice the write would
 * then reject. `exclude` is the article being edited.
 */
wireRouter.get('/api/wire/article-leads', requireRole(canFeedMedia), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const url = new URL(c.req.url);
  const q = (url.searchParams.get('q') ?? '').trim();
  const exclude = (url.searchParams.get('exclude') ?? '').trim() || null;
  try {
    // A series is one author's continuing coverage: only YOUR OWN articles
    // are offered as leads (drafts and pending included -- the lead often
    // isn't public yet when its first follow-up is drafted).
    const uid = currentUserId(c);
    const vals: unknown[] = [MAX_SERIES_PARTS, exclude, uid ?? ''];
    let where = `a.parent_article_id IS NULL
                 AND a.taken_down_at IS NULL
                 AND a.deleted_at IS NULL
                 AND a.author_id = $3
                 AND a.status IN ('published', 'draft', 'pending')
                 AND ($2::text IS NULL OR a.id <> $2)
                 AND (SELECT COUNT(*) FROM articles k WHERE k.parent_article_id = a.id) < $1`;
    if (q) { vals.push(`%${q}%`); where += ` AND a.title ILIKE $${vals.length}`; }
    const r = await pool.query(
      `SELECT a.id, a.slug, a.title, a.status, a.published_at, a.created_at,
              (SELECT COUNT(*)::int FROM articles k WHERE k.parent_article_id = a.id) AS parts
         FROM articles a
        WHERE ${where}
        ORDER BY COALESCE(a.published_at, a.created_at) DESC
        LIMIT 20`,
      vals,
    );
    return c.json({
      leads: r.rows.map((row) => ({
        id: row.id,
        slug: row.slug,
        title: row.title,
        // The picker labels anything not yet public, so it's obvious you're
        // attaching to something readers can't see yet.
        status: row.status,
        parts: Number(row.parts) || 0,
        remaining: MAX_SERIES_PARTS - (Number(row.parts) || 0),
        published_at: isoOrNull(row.published_at ?? row.created_at),
      })),
      maxParts: MAX_SERIES_PARTS,
    });
  } catch (err) {
    log.error({ err }, 'wire: article leads failed');
    return c.json({ error: 'failed to load articles' }, 500);
  }
});

wireRouter.post('/api/wire/articles', requireRole(canFeedMedia), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  try {
    const data = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const title = typeof data['title'] === 'string' ? data['title'].trim().slice(0, 300) : '';
    if (!title) return c.json({ error: 'title is required' }, 400);
    const excerpt = typeof data['excerpt'] === 'string' ? data['excerpt'].slice(0, 600) : '';
    const body = typeof data['body'] === 'string' ? data['body'].slice(0, 100_000) : '';
    // Pre-moderation: "publish" from a moderator goes live; from anyone else it
    // becomes 'pending' review. Drafts stay private to the author.
    const wantPublish = data['status'] === 'published';
    const authorId = currentUserId(c)!;
    const status = wantPublish ? ((!(await wireApprovalRequired(pool)) || (await canModerateWire(authorId))) ? 'published' : 'pending') : 'draft';
    const loc = cleanLocation(data);
    const agencies = cleanAgencies(data['agencies']);
    const incident = parseIncident(data);
    const incidentId = incident?.source_id ?? null;
    const incidentJson = incident ? JSON.stringify(incident) : null;
    const license = normaliseLicense(data['license']);
    const credit = typeof data['credit'] === 'string' ? data['credit'].trim().slice(0, 200) || null : null;
    // Photos are burned in client-side; this records the choice and drives the
    // video player's overlay (video can't be burned in without a transcode).
    const watermark = data['watermark'] === true;
    if (wantPublish && data['rights_affirmed'] !== true) return c.json({ error: 'you must confirm you own or have the rights to publish this' }, 400);
    // A location (State + LGA) is required to publish; the map pin stays
    // optional. Drafts may be saved without one.
    if (wantPublish && !loc.region) return c.json({ error: 'a location (state and LGA) is required' }, 400);
    const mv = validateMedia(data['media'], ARTICLE);
    if ('error' in mv) return c.json({ error: mv.error }, 400);
    const badMedia = await rejectForeignMedia(pool, mv.items, [], authorId);
    if (badMedia) return c.json({ error: badMedia }, 400);
    if (await findDuplicateImageHash(pool, mv.items, null)) {
      return c.json({ error: DUPLICATE_IMAGE_MSG, code: 'duplicate_image' }, 409);
    }
    const slug = await uniqueSlug(pool, title);
    // Optional: attach this article as a follow-up part of an existing series.
    const parentRes = await resolveSeriesParent(pool, data['parent_article_id'], null,
      { uid: authorId, isAdmin: await canManageUsers(authorId) });
    if ('error' in parentRes) return c.json({ error: parentRes.error }, 400);

    // Byline: the profile's chosen display name outranks the JWT's, which can
    // lag behind a rename until the token refreshes.
    let authorName = currentUserName(c);
    try {
      const pn = await pool.query<{ display_name: string | null }>(
        'SELECT display_name FROM user_profiles WHERE user_id = $1', [authorId]);
      authorName = (pn.rows[0]?.display_name || '').trim() || authorName;
    } catch { /* JWT name stands */ }
    const rightsAffirmed = data['rights_affirmed'] === true;
    const coAuthors = await cleanCoAuthors(pool, data['co_authors'], authorId);
    const client = await pool.connect();
    let newId: string;
    try {
      await client.query('BEGIN');
      const ins = await client.query<{ id: string }>(
        `INSERT INTO articles (author_id, author_name, title, slug, excerpt, body, status, published_at,
           location_type, region, lat, lng, agencies, incident_id, license, credit, rights_affirmed, incident, co_authors, watermark, parent_article_id)
         VALUES ($1,$2,$3,$4,$5,$6,$7,${status === 'published' ? 'now()' : 'NULL'},$8,$9,$10,$11,$12::jsonb,$13,$14,$15,$16,$17::jsonb,$18::jsonb,$19,$20) RETURNING id`,
        [authorId, authorName, title, slug, excerpt, body, status, loc.location_type, loc.region, loc.lat, loc.lng, JSON.stringify(agencies), incidentId, license, credit, rightsAffirmed, incidentJson, JSON.stringify(coAuthors), watermark, parentRes.parentId],
      );
      newId = ins.rows[0]!.id;
      await insertMediaRows(client, ARTICLE, newId, mv.items);
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
    await rememberCallsigns(pool, mv.units);
    await maybeAwardPostingTags(pool, authorId, status);
    if (status === 'pending') {
      notifyStaff(pool, {
        kind: 'wire_approval',
        event: 'new',
        ref: `article:${newId}`,
        title: title || 'Untitled article',
        subtitle: 'Article awaiting approval',
        fields: [
          { name: 'Author', value: currentUserName(c) },
          { name: 'Slug', value: slug },
          { name: 'Units', value: (mv.units || []).join(', ') },
        ],
      });
    }
    return c.json({ id: newId, slug, success: true, status }, 201);
  } catch (err) {
    log.error({ err }, 'wire: create article failed');
    return c.json({ error: 'failed to create article' }, 500);
  }
});

wireRouter.put('/api/wire/articles/:id', async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const id = c.req.param('id');
  const uid = currentUserId(c);
  if (!uid) return c.json({ error: 'authentication required' }, 401);
  try {
    // Enough of the old row to diff against for the edit log (below).
    const existing = await pool.query<any>(
      `SELECT author_id, status, published_at, taken_down_at, title, excerpt, body, location_type,
              region, lat, lng, agencies, incident_id, license, credit, watermark, co_authors,
              parent_article_id
         FROM articles WHERE id = $1`, [id]);
    if (existing.rowCount === 0) return c.json({ error: 'not found' }, 404);
    const prev = existing.rows[0]!;
    const isAdmin = await canManageUsers(uid);
    if (prev.author_id !== uid && !isAdmin) return c.json({ error: 'forbidden' }, 403);
    if (prev.taken_down_at) return c.json({ error: 'this content was removed following a rights complaint and cannot be edited' }, 409);
    const data = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const title = typeof data['title'] === 'string' ? data['title'].trim().slice(0, 300) : '';
    if (!title) return c.json({ error: 'title is required' }, 400);
    const excerpt = typeof data['excerpt'] === 'string' ? data['excerpt'].slice(0, 600) : '';
    const body = typeof data['body'] === 'string' ? data['body'].slice(0, 100_000) : '';
    // Pre-moderation, by the SAME rule as create: approval switched off, or a
    // moderator publishing, goes live; a contributor's "publish" becomes
    // 'pending' review (unless the article is already public, in which case
    // their edits stay live). Drafts stay drafts.
    //
    // This used to look at isAdmin alone, which meant the common path — save a
    // draft, publish it later — ignored both the wire_approval_required toggle
    // and wire:manager, so posts queued for review that nothing required.
    let status: string;
    if (data['status'] === 'published') {
      const publishesDirectly = isAdmin
        || !(await wireApprovalRequired(pool))
        || (await canModerateWire(uid));
      status = publishesDirectly || prev.status === 'published' ? 'published' : 'pending';
    } else status = 'draft';
    // A soft-removed article can't be re-published by its author — only a
    // moderator (canModerateWire ⊇ canManageUsers) may restore it.
    if (prev.status === 'removed' && !isAdmin) status = 'removed';
    const loc = cleanLocation(data);
    const agencies = cleanAgencies(data['agencies']);
    const incident = parseIncident(data);
    const incidentId = incident?.source_id ?? null;
    const incidentJson = incident ? JSON.stringify(incident) : null;
    const license = normaliseLicense(data['license']);
    const credit = typeof data['credit'] === 'string' ? data['credit'].trim().slice(0, 200) || null : null;
    // Photos are burned in client-side; this records the choice and drives the
    // video player's overlay (video can't be burned in without a transcode).
    const watermark = data['watermark'] === true;
    if (data['status'] === 'published' && data['rights_affirmed'] !== true) return c.json({ error: 'you must confirm you own or have the rights to publish this' }, 400);
    if (data['status'] === 'published' && !loc.region) return c.json({ error: 'a location (state and LGA) is required' }, 400);
    const mv = validateMedia(data['media'], ARTICLE);
    if ('error' in mv) return c.json({ error: mv.error }, 400);
    // The rows about to be replaced: what the post may keep without proving
    // ownership again, and what the composer doesn't send back but must not
    // lose. One read, used for both and for the cleanup diff below.
    const oldMedia = (await fetchMediaFor(pool, 'article', [id])).get(id) ?? [];
    // Ownership follows the article's author: an admin editing someone's post
    // re-sends that author's keys, which are theirs, not the admin's.
    const badMedia = await rejectForeignMedia(
      pool, mv.items, oldMedia.flatMap((m) => [m.r2_key, m.poster_r2_key]).filter(Boolean) as string[],
      prev.author_id);
    if (badMedia) return c.json({ error: badMedia }, 400);
    carryProcessedMedia(mv.items, oldMedia);
    if (await findDuplicateImageHash(pool, mv.items, id)) {
      return c.json({ error: DUPLICATE_IMAGE_MSG, code: 'duplicate_image' }, 409);
    }
    const slug = await uniqueSlug(pool, title, id);
    const coAuthors = await cleanCoAuthors(pool, data['co_authors'], prev.author_id);
    const parentRes = await resolveSeriesParent(pool, data['parent_article_id'], id, { uid, isAdmin });
    if ('error' in parentRes) return c.json({ error: parentRes.error }, 400);
    // First publish stamps published_at; keep the original on re-publish.
    const setPublished = status === 'published' && !prev.published_at ? ', published_at = now()' : '';
    const affirmSet = data['rights_affirmed'] === true ? ', rights_affirmed = true' : '';

    const oldImageIds = oldMedia
      .flatMap((m) => [m.cf_image_id, m.poster_cf_image_id]).filter(Boolean) as string[];
    const oldR2Keys = oldMedia
      .flatMap((m) => [m.r2_key, m.poster_r2_key]).filter(Boolean) as string[];
    // Snapshot BEFORE the update — cheap, and only used when the post is public.
    const beforeSnap: EditSnapshot = prev.status === 'published' ? {
      title: prev.title, excerpt: prev.excerpt, body: prev.body,
      location: { type: prev.location_type, region: prev.region, lat: prev.lat, lng: prev.lng },
      agencies: Array.isArray(prev.agencies) ? prev.agencies : [],
      incidentId: prev.incident_id, license: prev.license, credit: prev.credit,
      watermark: prev.watermark === true,
      coAuthors: Array.isArray(prev.co_authors) ? prev.co_authors : [],
      parentArticleId: prev.parent_article_id,
      mediaKeys: oldMedia.map(mediaKeyOf).filter(Boolean),
    } : {};
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `UPDATE articles SET title=$1, slug=$2, excerpt=$3, body=$4, status=$5, location_type=$6, region=$7,
           lat=$8, lng=$9, agencies=$10::jsonb, incident_id=$11, license=$12, credit=$13, incident=$15::jsonb, co_authors=$16::jsonb, watermark=$17, parent_article_id=$18, updated_at=now()${setPublished}${affirmSet} WHERE id=$14`,
        [title, slug, excerpt, body, status, loc.location_type, loc.region, loc.lat, loc.lng, JSON.stringify(agencies), incidentId, license, credit, id, incidentJson, JSON.stringify(coAuthors), watermark, parentRes.parentId],
      );
      await client.query('DELETE FROM wire_media WHERE parent_type=$1 AND parent_id=$2', ['article', id]);
      await insertMediaRows(client, ARTICLE, id, mv.items);
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
    await recordEdit(pool, 'article', id, prev.status, uid, currentUserName(c), beforeSnap, {
      title, excerpt, body,
      location: { type: loc.location_type, region: loc.region, lat: loc.lat, lng: loc.lng },
      agencies, incidentId, license, credit, watermark, coAuthors,
      parentArticleId: parentRes.parentId,
      mediaKeys: mv.items.map(mediaKeyOf).filter(Boolean),
    });
    await rememberCallsigns(pool, mv.units);
    // Articles are the one type that can be created as a draft and published
    // later, so the create-time award would miss them entirely. Only fires on
    // the transition OUT of draft — re-saving a live article awards nothing
    // new (and the grant is idempotent regardless).
    if (prev.status === 'draft' && status !== 'draft') {
      await maybeAwardPostingTags(pool, prev.author_id, status);
    }
    const keptIds = new Set(mv.items.flatMap((m) => [m.cf_image_id, m.poster_cf_image_id]).filter(Boolean) as string[]);
    for (const old of oldImageIds) if (!keptIds.has(old)) await deleteCfImage(old);
    const keptKeys = new Set(mv.items.flatMap((m) => [m.r2_key, m.poster_r2_key]).filter(Boolean) as string[]);
    for (const old of oldR2Keys) if (!keptKeys.has(old)) await deleteUnreferencedR2Object(pool, old);
    // A submission for review has to announce itself, exactly as a create
    // does. Without this, publishing a saved draft (the usual way a post goes
    // out) sat in the queue until somebody happened to open the staff page.
    if (status === 'pending' && prev.status !== 'pending') {
      notifyStaff(pool, {
        kind: 'wire_approval',
        event: 'new',
        ref: `article:${id}`,
        title: title || 'Untitled article',
        subtitle: 'Article awaiting approval',
        fields: [
          { name: 'Author', value: currentUserName(c) },
          { name: 'Slug', value: slug },
          { name: 'Units', value: (mv.units || []).join(', ') },
        ],
      });
    }
    return c.json({ success: true, slug });
  } catch (err) {
    log.error({ err, id }, 'wire: update article failed');
    return c.json({ error: 'failed to update article' }, 500);
  }
});

wireRouter.delete('/api/wire/articles/:id', async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const id = c.req.param('id');
  const uid = currentUserId(c);
  if (!uid) return c.json({ error: 'authentication required' }, 401);
  try {
    const existing = await pool.query<{ author_id: string }>('SELECT author_id FROM articles WHERE id = $1', [id]);
    if (existing.rowCount === 0) return c.json({ error: 'not found' }, 404);
    if (existing.rows[0]!.author_id !== uid && !(await canManageUsers(uid))) return c.json({ error: 'forbidden' }, 403);
    // Soft delete: hidden at once, PURGED (row + media) by wirePurge.ts
    // after the recovery window. The author can recover it from their
    // profile until then.
    await pool.query('UPDATE articles SET deleted_at = now(), updated_at = now() WHERE id = $1 AND deleted_at IS NULL', [id]);
    return c.json({ success: true, recovery_days: RECOVERY_DAYS });
  } catch (err) {
    log.error({ err, id }, 'wire: delete article failed');
    return c.json({ error: 'failed to delete article' }, 500);
  }
});

// Undo a deletion while it's still inside the recovery window.
wireRouter.post('/api/wire/articles/:id/recover', async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const id = c.req.param('id');
  const uid = currentUserId(c);
  if (!uid) return c.json({ error: 'authentication required' }, 401);
  try {
    const existing = await pool.query<{ author_id: string }>('SELECT author_id FROM articles WHERE id = $1 AND deleted_at IS NOT NULL', [id]);
    if (existing.rowCount === 0) return c.json({ error: 'not found' }, 404);
    if (existing.rows[0]!.author_id !== uid && !(await canManageUsers(uid))) return c.json({ error: 'forbidden' }, 403);
    await pool.query('UPDATE articles SET deleted_at = NULL, updated_at = now() WHERE id = $1', [id]);
    return c.json({ success: true });
  } catch (err) {
    log.error({ err, id }, 'wire: recover article failed');
    return c.json({ error: 'failed to recover article' }, 500);
  }
});

wireRouter.post('/api/wire/articles/:id/remove', requireRole(canModerateWire), async (c) => {
  return softRemove(c, ARTICLE);
});

wireRouter.post('/api/wire/articles/:id/view', async (c) => {
  return countView(c, 'article', 'articles');
});

// Legacy alias: pre-merge pages count views at the old media path (same ids).
wireRouter.post('/api/wire/media/:id/view', async (c) => {
  return countView(c, 'article', 'articles');
});

// ===========================================================================
// PENDING REVIEW (pre-moderation queue)
// ===========================================================================

// Per-post edit history. Public, because the point of it is disclosure: a
// reader who saw the original should be able to see that (and what) it changed.
// Only edits made AFTER publication are ever recorded — see recordEdit — so
// nothing here reveals a draft or a rejected submission.
//
// Visibility mirrors the detail endpoint: if the post itself isn't visible to
// this caller, neither is its history.
wireRouter.get('/api/wire/edits/:type/:id', async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  if (!(await wireReadable(c))) return c.json({ error: 'not found' }, 404);
  // Every parent is an article: media_post edit histories were rewritten to
  // 'article' in 086 (ids preserved), so the legacy type name lands here too.
  const type = 'article';
  const id = c.req.param('id');
  try {
    const table = 'articles';
    const parent = await pool.query<{ author_id: string; status: string; taken_down_at: unknown }>(
      `SELECT author_id, status, taken_down_at FROM ${table} WHERE id = $1`, [id]);
    if (parent.rowCount === 0) return c.json({ error: 'not found' }, 404);
    const row = parent.rows[0]!;
    const uid = currentUserId(c);
    const isAuthor = !!(uid && row.author_id === uid);
    const isAdmin = !!(uid && (await canManageUsers(uid)));
    if ((row.taken_down_at || row.status !== 'published') && !isAuthor && !isAdmin) {
      return c.json({ error: 'not found' }, 404);
    }
    const r = await pool.query(
      `SELECT id, editor_id, editor_name, changes, created_at
         FROM wire_edits WHERE parent_type = $1 AND parent_id = $2
        ORDER BY created_at DESC LIMIT 100`,
      [type, id],
    );
    const avatars = await avatarMap(pool, r.rows.map((e) => e.editor_id));
    const edits = r.rows.map((e) => ({
      id: e.id,
      editor: { id: e.editor_id, name: e.editor_name, avatar_url: avatars.get(e.editor_id) ?? null },
      changes: Array.isArray(e.changes) ? e.changes : [],
      created_at: isoOrNull(e.created_at),
    }));
    return c.json({ edits });
  } catch (err) {
    log.error({ err, id }, 'wire: list edits failed');
    return c.json({ error: 'failed to load edit history' }, 500);
  }
});

wireRouter.get('/api/wire/pending', requireRole(canModerateWire), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  try {
    const [a, f] = await Promise.all([
      pool.query(`SELECT * FROM articles WHERE status='pending' AND deleted_at IS NULL ORDER BY created_at DESC LIMIT 100`),
      pool.query(`SELECT * FROM fleet_vehicles WHERE status='pending' AND deleted_at IS NULL ORDER BY created_at DESC LIMIT 100`),
    ]);
    const aMedia = await fetchMediaFor(pool, 'article', a.rows.map((r) => r.id));
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const items: any[] = [
      ...a.rows.map((r) => shapeArticle(r, aMedia.get(r.id) ?? [])),
      ...f.rows.map((r) => shapeFleetVehicle(r)),
    ].sort((x, y) => new Date(String(y['created_at'] || 0)).getTime() - new Date(String(x['created_at'] || 0)).getTime());
    return c.json({ items, pendingCount: items.length });
  } catch (err) {
    log.error({ err }, 'wire: pending list failed');
    return c.json({ error: 'failed to list pending' }, 500);
  }
});

wireRouter.post('/api/wire/articles/:id/approve', requireRole(canModerateWire), (c) => reviewPost(c, ARTICLE, 'approve'));
wireRouter.post('/api/wire/articles/:id/reject', requireRole(canModerateWire), (c) => reviewPost(c, ARTICLE, 'reject'));

// Approval-mode toggle. Read allowed for contributors (so compose can label the
// button correctly); only moderators may change it.
wireRouter.get('/api/wire/settings', requireRole(canFeedMedia), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const uid = currentUserId(c);
  return c.json({
    approval_required: await wireApprovalRequired(pool),
    wire_public: await wirePublic(pool),
    auto_tags: await autoTagsEnabled(pool),
    // The UI renders the two launch switches read-only for non-owners rather
    // than hiding them, so a moderator can see the current state.
    can_edit_launch: !!(uid && (await isOwner(uid))),
  });
});

wireRouter.put('/api/wire/settings', requireRole(canModerateWire), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  try {
    const d = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    const uid = currentUserId(c) ?? null;

    // Taking The Wire public, and switching off the badges that reward the
    // pre-launch window, are both one-way-feeling decisions — owner only. The
    // route itself is moderator-gated for approval_required, so these two
    // fields carry their own check.
    const wantsLaunchChange = 'wire_public' in d || 'auto_tags' in d;
    if (wantsLaunchChange && !(uid && (await isOwner(uid)))) {
      return c.json({ error: 'only the owner can change the launch settings' }, 403);
    }
    if (typeof d['wire_public'] === 'boolean') {
      await setWireSetting(pool, 'wire_public', d['wire_public'], uid);
    }
    if (typeof d['auto_tags'] === 'boolean') {
      await setWireSetting(pool, 'wire_auto_tags', d['auto_tags'], uid);
    }

    if ('approval_required' in d) {
      const val = d['approval_required'] === false ? 'false' : 'true';
      await pool.query(
        `INSERT INTO app_settings (key, value, updated_by, updated_at) VALUES ('wire_approval_required', $1, $2, now())
         ON CONFLICT (key) DO UPDATE SET value = $1, updated_by = $2, updated_at = now()`,
        [val, uid],
      );
    }

    return c.json({
      success: true,
      approval_required: await wireApprovalRequired(pool),
      wire_public: await wirePublic(pool),
      auto_tags: await autoTagsEnabled(pool),
    });
  } catch (err) {
    log.error({ err }, 'wire: settings update failed');
    return c.json({ error: 'failed to update settings' }, 500);
  }
});

// ===========================================================================
// shared mutating helpers
// ===========================================================================

// eslint-disable-next-line @typescript-eslint/no-explicit-any
async function reviewPost(c: any, cfg: EntityCfg, action: 'approve' | 'reject') {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const id = c.req.param('id');
  const note = await noteFromBody(c);
  const newStatus = action === 'approve' ? 'published' : 'rejected';
  // Approving an article stamps published_at on first publish.
  const publishSet = action === 'approve' && cfg.parentType === 'article' ? ', published_at = COALESCE(published_at, now())' : '';
  try {
    const r = await pool.query(
      `UPDATE ${cfg.table} SET status=$1${publishSet}, reviewed_by=$2, reviewed_by_name=$3, reviewed_at=now(), review_note=$4, updated_at=now()
       WHERE id=$5 AND status='pending' RETURNING id`,
      [newStatus, currentUserId(c) ?? null, currentUserName(c), note, id],
    );
    if (r.rowCount === 0) return c.json({ error: 'not found or already reviewed' }, 404);
    notifyStaff(pool, {
      kind: 'wire_approval',
      event: 'resolved',
      ref: `${cfg.parentType}:${id}`,
      title: cfg.parentType === 'article' ? 'Article' : 'Fleet vehicle',
      status: action === 'approve' ? 'approved' : 'rejected',
      actor: currentUserName(c),
      fields: [{ name: 'Review note', value: note, inline: false }],
    });
    return c.json({ success: true });
  } catch (err) {
    log.error({ err, id, table: cfg.table, action }, 'wire: review failed');
    return c.json({ error: 'failed to review' }, 500);
  }
}

async function imageIdsFor(pool: Pool, parentType: string, parentId: string): Promise<string[]> {
  const r = await pool.query<{ cf_image_id: string | null; poster_cf_image_id: string | null }>(
    'SELECT cf_image_id, poster_cf_image_id FROM wire_media WHERE parent_type=$1 AND parent_id=$2',
    [parentType, parentId],
  );
  const ids: string[] = [];
  for (const row of r.rows) {
    if (row.cf_image_id) ids.push(row.cf_image_id);
    if (row.poster_cf_image_id) ids.push(row.poster_cf_image_id);
  }
  return ids;
}

async function r2KeysFor(pool: Pool, parentType: string, parentId: string): Promise<string[]> {
  const r = await pool.query<{ r2_key: string | null; poster_r2_key: string | null }>(
    'SELECT r2_key, poster_r2_key FROM wire_media WHERE parent_type=$1 AND parent_id=$2',
    [parentType, parentId],
  );
  const keys: string[] = [];
  for (const row of r.rows) {
    if (row.r2_key) keys.push(row.r2_key);
    if (row.poster_r2_key) keys.push(row.poster_r2_key);
  }
  return keys;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
async function softRemove(c: any, cfg: EntityCfg) {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const id = c.req.param('id');
  try {
    const r = await pool.query(
      `UPDATE ${cfg.table} SET status='removed', removed_by=$1, removed_by_name=$2, removed_at=now(), updated_at=now()
       WHERE id=$3 AND status <> 'removed' RETURNING id`,
      [currentUserId(c) ?? null, currentUserName(c), id],
    );
    if (r.rowCount === 0) return c.json({ error: 'not found' }, 404);
    return c.json({ success: true });
  } catch (err) {
    log.error({ err, id, table: cfg.table }, 'wire: remove failed');
    return c.json({ error: 'failed to remove' }, 500);
  }
}

// ===========================================================================
// TAKEDOWNS (DMCA-style notice-and-takedown)
// ===========================================================================

// media_post maps to articles too: 086 rewrote stored notices, but a row
// that slipped through must still resolve rather than hit a renamed table.
const TARGET_TABLE: Record<string, string> = { media_post: 'articles', article: 'articles' };

// Public intake: anyone may file a notice (key-gated like other public routes,
// no login required — a rights holder isn't a site user).
wireRouter.post('/api/wire/takedown', async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  try {
    const d = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
    // media_post is accepted as a legacy name and stored as article (086
    // rewrote existing notices the same way; the ids carried over).
    const targetType = d['target_type'] === 'article' || d['target_type'] === 'media_post' ? 'article' : null;
    const targetId = typeof d['target_id'] === 'string' ? d['target_id'] : '';
    const name = typeof d['reporter_name'] === 'string' ? d['reporter_name'].trim().slice(0, 200) : '';
    const email = typeof d['reporter_email'] === 'string' ? d['reporter_email'].trim().slice(0, 200) : '';
    const complaint = typeof d['complaint'] === 'string' ? d['complaint'].trim().slice(0, 5000) : '';
    const org = typeof d['reporter_org'] === 'string' ? d['reporter_org'].trim().slice(0, 200) || null : null;
    let originalUrl = typeof d['original_url'] === 'string' ? d['original_url'].trim().slice(0, 500) || null : null;
    // Only http(s) — the staff review UI renders this as a clickable link, so a
    // javascript:/data: scheme (survives HTML-escaping) must never be stored.
    if (originalUrl && !/^https?:\/\//i.test(originalUrl)) originalUrl = null;
    if (!targetType || !targetId) return c.json({ error: 'target_type and target_id are required' }, 400);
    if (!name || !email || !complaint) return c.json({ error: 'name, email and a description are required' }, 400);
    if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) return c.json({ error: 'a valid email is required' }, 400);
    // The two sworn statements a valid notice must carry.
    if (d['good_faith'] !== true || d['accuracy'] !== true) {
      return c.json({ error: 'both good-faith and accuracy statements must be confirmed' }, 400);
    }
    // Denormalise the target title for the review queue (best-effort).
    let title: string | null = null;
    try {
      const t = await pool.query<{ title: string }>(`SELECT title FROM ${TARGET_TABLE[targetType]} WHERE id = $1`, [targetId]);
      title = t.rows[0]?.title ?? null;
    } catch { /* leave null */ }
    const td = await pool.query<{ id: string }>(
      `INSERT INTO wire_takedowns (target_type, target_id, target_title, reporter_name, reporter_email, reporter_org, complaint, original_url, good_faith, accuracy)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,true,true) RETURNING id`,
      [targetType, targetId, title, name, email, org, complaint, originalUrl],
    );
    log.warn({ targetType, targetId }, 'wire: takedown notice filed');
    // The notice itself, in the private staff channel: a takedown cannot be
    // assessed without knowing who filed it and what they are claiming, and
    // staff have to be able to reply to the reporter.
    notifyStaff(pool, {
      kind: 'wire_takedown',
      event: 'new',
      ref: String(td.rows[0]?.id ?? ''),
      title: title || 'Untitled post',
      subtitle: 'Takedown notice filed',
      fields: [
        { name: 'Target', value: `${targetType} ${targetId}` },
        { name: 'Reporter', value: name },
        { name: 'Organisation', value: org },
        { name: 'Email', value: email },
        { name: 'Original URL', value: originalUrl, inline: false },
        { name: 'Complaint', value: complaint, inline: false },
      ],
    });
    return c.json({ success: true });
  } catch (err) {
    log.error({ err }, 'wire: takedown intake failed');
    return c.json({ error: 'failed to file notice' }, 500);
  }
});

wireRouter.get('/api/wire/takedowns', requireRole(canModerateWire), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  try {
    const status = new URL(c.req.url).searchParams.get('status') || 'pending';
    const r = await pool.query(
      `SELECT * FROM wire_takedowns WHERE status = $1 ORDER BY created_at DESC LIMIT 200`, [status]);
    const pc = await pool.query<{ n: string }>(`SELECT COUNT(*) AS n FROM wire_takedowns WHERE status = 'pending'`);
    const takedowns = r.rows.map((row) => ({
      ...row,
      created_at: isoOrNull(row.created_at),
      reviewed_at: isoOrNull(row.reviewed_at),
    }));
    return c.json({ takedowns, pendingCount: Number(pc.rows[0]?.n ?? 0) });
  } catch (err) {
    log.error({ err }, 'wire: list takedowns failed');
    return c.json({ error: 'failed to list takedowns' }, 500);
  }
});

wireRouter.post('/api/wire/takedowns/:id/uphold', requireRole(canModerateWire), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const id = c.req.param('id');
  const note = await noteFromBody(c);
  try {
    const t = await pool.query<{ target_type: string; target_id: string; status: string }>(
      'SELECT target_type, target_id, status FROM wire_takedowns WHERE id = $1', [id]);
    if (t.rowCount === 0) return c.json({ error: 'not found' }, 404);
    const row = t.rows[0]!;
    if (row.status !== 'pending') return c.json({ error: 'already reviewed' }, 409);
    const table = TARGET_TABLE[row.target_type];
    if (!table) return c.json({ error: 'bad target' }, 400);
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      // Soft-remove + tombstone the target (retained for the audit trail). Claim
      // the notice atomically so a double-submit can't re-remove / re-stamp.
      const claim = await client.query(
        `UPDATE wire_takedowns SET status='upheld', action_note=$1, reviewed_by=$2, reviewed_by_name=$3, reviewed_at=now()
         WHERE id=$4 AND status='pending' RETURNING id`,
        [note, currentUserId(c) ?? null, currentUserName(c), id],
      );
      if (claim.rowCount === 0) { await client.query('ROLLBACK'); return c.json({ error: 'already reviewed' }, 409); }
      await client.query(
        `UPDATE ${table} SET status='removed', taken_down_at=now(), removed_by=$1, removed_by_name=$2, removed_at=now(), updated_at=now() WHERE id=$3`,
        [currentUserId(c) ?? null, currentUserName(c), row.target_id],
      );
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
    // DMCA purge: delete the target's media rows and their R2/Cloudflare objects
    // so the infringing bytes are actually gone (and can't be re-linked via the
    // hash-dedup path). Best-effort — the tombstone stands regardless.
    try {
      const imgIds = await imageIdsFor(pool, row.target_type, row.target_id);
      const r2keys = await r2KeysFor(pool, row.target_type, row.target_id);
      await pool.query('DELETE FROM wire_media WHERE parent_type=$1 AND parent_id=$2', [row.target_type, row.target_id]);
      for (const iid of imgIds) await deleteCfImage(iid);
      for (const k of r2keys) await deleteUnreferencedR2Object(pool, k);
    } catch (e) {
      log.warn({ e, id }, 'wire: takedown media purge failed (bytes may remain)');
    }
    notifyStaff(pool, {
      kind: 'wire_takedown',
      event: 'resolved',
      ref: String(id),
      title: 'Takedown notice',
      status: 'upheld',
      actor: currentUserName(c),
      fields: [{ name: 'Target', value: `${row.target_type} ${row.target_id}` }],
    });
    return c.json({ success: true });
  } catch (err) {
    log.error({ err, id }, 'wire: uphold takedown failed');
    return c.json({ error: 'failed to uphold' }, 500);
  }
});

wireRouter.post('/api/wire/takedowns/:id/reject', requireRole(canModerateWire), async (c) => {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const id = c.req.param('id');
  const note = await noteFromBody(c);
  try {
    const r = await pool.query(
      `UPDATE wire_takedowns SET status='rejected', action_note=$1, reviewed_by=$2, reviewed_by_name=$3, reviewed_at=now()
       WHERE id=$4 AND status='pending' RETURNING id`,
      [note, currentUserId(c) ?? null, currentUserName(c), id],
    );
    if (r.rowCount === 0) return c.json({ error: 'not found or already reviewed' }, 404);
    notifyStaff(pool, {
      kind: 'wire_takedown',
      event: 'resolved',
      ref: String(id),
      title: 'Takedown notice',
      status: 'rejected',
      actor: currentUserName(c),
      fields: [{ name: 'Reason', value: note, inline: false }],
    });
    return c.json({ success: true });
  } catch (err) {
    log.error({ err, id }, 'wire: reject takedown failed');
    return c.json({ error: 'failed to reject' }, 500);
  }
});

// eslint-disable-next-line @typescript-eslint/no-explicit-any
async function noteFromBody(c: any): Promise<string | null> {
  const d = (await c.req.json().catch(() => ({}))) as Record<string, unknown>;
  return typeof d['note'] === 'string' ? d['note'].trim().slice(0, 2000) || null : null;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
async function countView(c: any, parentType: string, table: string) {
  const pool = await getPool();
  if (!pool) return c.json(DB_UNAVAILABLE, 503);
  const id = c.req.param('id');
  try {
    // The author's (and any co-author's) own views don't count — only other
    // users. When a logged-in user hits this, skip counting if they're credited.
    const uid = currentUserId(c);
    if (uid) {
      const a = await pool.query<{ author_id: string; views: string; co_authors: unknown }>(`SELECT author_id, views, co_authors FROM ${table} WHERE id = $1`, [id]);
      if (a.rowCount === 0) return c.json({ error: 'not found' }, 404);
      const coIds = Array.isArray(a.rows[0]!.co_authors) ? (a.rows[0]!.co_authors as { id?: string }[]).map((x) => x?.id) : [];
      if (a.rows[0]!.author_id === uid || coIds.includes(uid)) return c.json({ views: Number(a.rows[0]!.views) || 0, self: true });
    }
    const hash = viewerHash(clientIp(c), c.req.header('user-agent') || '');
    const ins = await pool.query(
      `INSERT INTO wire_views (parent_type, parent_id, viewer_hash, day)
       VALUES ($1,$2,$3, CURRENT_DATE) ON CONFLICT DO NOTHING RETURNING parent_id`,
      [parentType, id, hash],
    );
    if ((ins.rowCount ?? 0) > 0) {
      const upd = await pool.query<{ views: string }>(
        `UPDATE ${table} SET views = views + 1 WHERE id = $1 RETURNING views`, [id]);
      return c.json({ views: Number(upd.rows[0]?.views ?? 0) });
    }
    const cur = await pool.query<{ views: string }>(`SELECT views FROM ${table} WHERE id = $1`, [id]);
    return c.json({ views: Number(cur.rows[0]?.views ?? 0), deduped: true });
  } catch (err) {
    log.error({ err, id, parentType }, 'wire: view count failed');
    return c.json({ error: 'failed to record view' }, 500);
  }
}
