/**
 * GET /api/pager/filter-options: the choices for the /logs page's pager
 * filters, for the window the page is showing.
 *
 *   types      incident types of pager messages archived in the window, with
 *              how many messages had each (most common first)
 *   agencies   agencies of those messages, plus every agency Pagermon tags a
 *              capcode with (count 0 when none paged in the window)
 *   capcodes   every capcode Pagermon knows, with alias and agency, for the
 *              capcode picker (capcode without leading zeros)
 *
 * The window takes the same parameters as /api/data/history: hours, or
 * date_from / date_to; with neither, the last 31 days (the cap, and /logs' "All").
 * Answers are cached for five minutes per window. The window is widened to
 * five-minute boundaries first, so a rolling "last N hours" window keeps one
 * cache entry for five minutes instead of a new one every minute. The capcode
 * list is the same for every window and is cached on its own.
 * Everything here is already public on the map and the logs page.
 */
import { Hono } from 'hono';
import { getPool } from '../db/pool.js';
import { log } from '../lib/log.js';
import { scoped } from '../services/auth/apiKeyScopes.js';
import {
  pagerCapcodeList,
  pagerFilterOptions,
  type PagerCapcodeEntry,
  type PagerFilterOptions,
} from '../services/pagerFilterOptions.js';
import { parseDateBoundary } from './data-history.js';

export const pagerFiltersRouter = new Hono();

const MAX_WINDOW_SECS = 31 * 86400;
const CACHE_MS = 5 * 60 * 1000;
const cache = new Map<string, { at: number; body: PagerFilterOptions & { capcodes: PagerCapcodeEntry[] } }>();
/** Window rounding for the cache key: since down, until up, to this many seconds. */
export const WINDOW_BUCKET_SECS = 300;
let capcodeCache: { at: number; list: PagerCapcodeEntry[] } | null = null;

/** The window widened to WINDOW_BUCKET_SECS boundaries, and its cache key. */
export function bucketWindow(w: { since: number; until: number }): { since: number; until: number; key: string } {
  const since = Math.floor(w.since / WINDOW_BUCKET_SECS) * WINDOW_BUCKET_SECS;
  const until = Math.ceil(w.until / WINDOW_BUCKET_SECS) * WINDOW_BUCKET_SECS;
  return { since, until, key: `${since}|${until}` };
}

async function cachedCapcodeList(pool: Parameters<typeof pagerCapcodeList>[0]): Promise<PagerCapcodeEntry[]> {
  if (capcodeCache && Date.now() - capcodeCache.at < CACHE_MS) return capcodeCache.list;
  const list = await pagerCapcodeList(pool);
  capcodeCache = { at: Date.now(), list };
  return list;
}

/** since/until (epoch seconds) from the request, as /history reads them. */
export function filterOptionsWindow(q: URLSearchParams, nowSecs: number): { since: number; until: number } {
  let until = parseDateBoundary(q.get('date_to'), true) ?? nowSecs;
  if (until > nowSecs) until = nowSecs;
  let since = parseDateBoundary(q.get('date_from'), false);
  if (since === null) {
    // hours, as /logs sends it; none at all is the page's "All" (the cap).
    const hours = Number.parseInt(q.get('hours') ?? '', 10);
    since = Number.isFinite(hours) && hours > 0 ? until - hours * 3600 : until - MAX_WINDOW_SECS;
  }
  if (until - since > MAX_WINDOW_SECS) since = until - MAX_WINDOW_SECS;
  if (since > until) since = until;
  return { since, until };
}

pagerFiltersRouter.get(
  '/api/pager/filter-options',
  scoped({ feed: 'pager', window: 'history' }),
  async (c) => {
    const nowSecs = Math.floor(Date.now() / 1000);
    const { since, until, key } = bucketWindow(
      filterOptionsWindow(new URL(c.req.url).searchParams, nowSecs),
    );
    const hit = cache.get(key);
    if (hit && Date.now() - hit.at < CACHE_MS) return c.json(hit.body);
    const pool = await getPool();
    if (!pool) return c.json({ error: 'unavailable', message: 'The archive database is not configured.' }, 503);
    try {
      const [opts, capcodes] = await Promise.all([
        pagerFilterOptions(pool, since, until),
        cachedCapcodeList(pool),
      ]);
      const body = { ...opts, capcodes };
      if (cache.size > 200) cache.clear();
      cache.set(key, { at: Date.now(), body });
      return c.json(body);
    } catch (err) {
      log.error({ err }, 'pager filter-options error');
      return c.json({ error: 'unavailable', message: 'Could not read the pager archive.' }, 503);
    }
  },
);
