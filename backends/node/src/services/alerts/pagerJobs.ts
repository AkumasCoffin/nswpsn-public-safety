/**
 * Fleet jobs from pager messages.
 *
 * Fleets can have pager presets (fleet_presets.kind = 'pager') next to their
 * radio presets. A pager preset picks capcodes and/or incident types: any
 * picked value matches within a filter, and when both are set a page must
 * match both (same as the Discord pager filters).
 *
 * Each tick reads the pager feed the pager source already keeps in memory
 * (Pagermon is polled every 60s), so this adds no load upstream. A matching
 * page makes one job per incident per preset; later pages of the same
 * incident join that job without a new push, and a stop message adds a note
 * that goes to the job's drivers. Only pages with incident coordinates give
 * the job a pin: FRNSW station positions are where the truck left from, not
 * where the job is.
 */
import { log } from '../../lib/log.js';
import type { PagerMessage } from '../../sources/pager.js';
import { getPool } from '../../db/pool.js';
import { addJobNote, attachPage, createJob, findPagerJob, type JobReception } from './fleets.js';

export interface PagerPreset {
  id: number;
  fleet_id: number;
  name: string;
  pager_capcodes: string[];
  pager_types: string[];
}

// Same rules as normalizeCapcode (api/node-data.ts) and pagerTypeKey
// (services/pagerFilterOptions.ts), kept here so the alerts code doesn't load
// those modules (and their routers) just to compare two strings.
/** Capcode for matching: trimmed, no leading zeros ('000' -> '0'). */
export function normalizeCapcode(v: unknown): string {
  const s = String(v ?? '').trim();
  const stripped = s.replace(/^0+/, '');
  return stripped === '' ? (s === '' ? '' : '0') : stripped;
}
/** Incident type for matching: upper-case, single-spaced. */
export function pagerTypeKey(v: string): string {
  return v.replace(/\s+/g, ' ').trim().toUpperCase();
}

/** Page ids already looked at. null until the first tick sets the baseline. */
let seen: Set<string> | null = null;
let running = false;
/** When the baseline was taken (unix seconds). */
let baselineSecs = 0;
/** No new page has arrived since the baseline yet. */
let firstSinceBaseline = true;

/**
 * Pages stamped more than this before the baseline never make or join a job.
 * The baseline alone can't be trusted: on start the pager snapshot may be
 * restored from disk (stale), and the first live fetch would then turn every
 * page since the last shutdown into jobs and driver offers. Measured against
 * the baseline, not the clock, so pages that arrive late after a Pagermon
 * outage while running still count.
 */
export const PAGE_MAX_AGE_SECS = 15 * 60;

/** A page older than this never makes or joins a job, however long this has
 *  been running: a node back from a long outage delivers what it queued. */
export const PAGE_MAX_BACKLOG_SECS = 24 * 60 * 60;

/** What freshPages measures against: the baseline, or a day ago if later. */
export function pagesSince(baseline: number, nowSecs: number): number {
  return Math.max(baseline, nowSecs - PAGE_MAX_BACKLOG_SECS);
}

/**
 * New pages worth acting on: not seen before, and not stamped long before the
 * baseline. An undated page is only trusted once a new page has come in after
 * the baseline (the first change may be a stale feed catching up).
 */
export function freshPages(
  messages: PagerMessage[],
  seenIds: Set<string>,
  sinceSecs: number,
  firstChange = false,
): PagerMessage[] {
  return messages.filter((m) => {
    if (seenIds.has(String(m.id))) return false;
    if (m.timestamp == null) return !firstChange;
    return m.timestamp >= sinceSecs - PAGE_MAX_AGE_SECS;
  });
}

/** OR within capcodes / types, AND across the two when both are set. */
export function pagerPresetMatches(p: Pick<PagerPreset, 'pager_capcodes' | 'pager_types'>, m: PagerMessage): boolean {
  const caps = p.pager_capcodes ?? [];
  const types = p.pager_types ?? [];
  if (caps.length === 0 && types.length === 0) return false;
  if (caps.length > 0 && !caps.includes(normalizeCapcode(m.capcode))) return false;
  if (types.length > 0 && !types.includes(pagerTypeKey(m.type ?? ''))) return false;
  return true;
}

function pageOf(m: PagerMessage): JobReception {
  return {
    id: `p${m.id}`,
    ts: m.timestamp ?? Math.floor(Date.now() / 1000),
    text: (m.message ?? '').trim(),
    capcode: m.capcode,
    alias: m.alias,
  };
}

function locationOf(m: PagerMessage): { lat: number; lng: number; address: string } | null {
  if (m.location !== 'incident' || m.lat == null || m.lon == null) return null;
  return { lat: m.lat, lng: m.lon, address: (m.address_text ?? '').trim() };
}

async function loadPagerPresets(): Promise<PagerPreset[]> {
  const p = await getPool();
  if (!p) return [];
  const r = await p.query<PagerPreset>(
    `SELECT fp.id, fp.fleet_id, fp.name, fp.pager_capcodes, fp.pager_types
       FROM fleet_presets fp JOIN fleets f ON f.id = fp.fleet_id
      WHERE fp.enabled AND fp.kind = 'pager' AND f.status = 'approved'
      ORDER BY fp.id`,
  );
  return r.rows;
}

/** For tests. */
export function resetPagerJobs(): void {
  seen = null;
  baselineSecs = 0;
  firstSinceBaseline = true;
  running = false;
}

/** Look at new pages and make or extend fleet jobs. Never throws. */
export async function runPagerJobsOnce(feed?: PagerMessage[]): Promise<number> {
  if (running) return 0;
  running = true;
  let made = 0;
  try {
    const messages = feed ?? (await import('../../sources/pager.js')).pagerSnapshot().messages;
    if (seen === null) {
      // No pages yet (the pager source hasn't fetched): wait for some.
      if (messages.length === 0) return 0;
      // First tick after start: everything already in the feed is old.
      seen = new Set(messages.map((m) => String(m.id)));
      baselineSecs = Date.now() / 1000;
      firstSinceBaseline = true;
      log.info({ pages: seen.size }, 'fleet pager jobs: baseline set (no jobs)');
      return 0;
    }
    const fresh = freshPages(messages, seen, pagesSince(baselineSecs, Date.now() / 1000), firstSinceBaseline);
    if (messages.some((m) => !seen!.has(String(m.id)))) firstSinceBaseline = false;
    for (const m of messages) seen.add(String(m.id));
    // Keep the set from growing forever: the feed only holds the last 100.
    if (seen.size > 2000) seen = new Set(messages.map((m) => String(m.id)));
    if (fresh.length === 0) return 0;

    const presets = await loadPagerPresets();
    if (presets.length === 0) return 0;
    // Oldest first, so the first page of an incident makes the job.
    fresh.sort((a, b) => (a.timestamp ?? 0) - (b.timestamp ?? 0));
    for (const m of fresh) {
      for (const p of presets) {
        if (!pagerPresetMatches(p, m)) continue;
        const key = m.incident_id || `id-${m.id}`;
        try {
          const existing = await findPagerJob(p.id, key);
          if (existing) {
            const added = await attachPage(existing.id, pageOf(m), locationOf(m));
            if (added && m.is_stop && !['done', 'cancelled', 'missed'].includes(existing.status)) {
              await addJobNote(existing.id, p.fleet_id, null, `Stop message: ${(m.message ?? '').trim()}`.slice(0, 500));
            }
            continue;
          }
          // A stop message on its own is not a job.
          if (m.is_stop) continue;
          const type = (m.type ?? '').trim();
          const jobId = await createJob({
            fleetId: p.fleet_id,
            presetId: p.id,
            presetName: p.name,
            talkgroup: 0,
            talkgroupName: m.alias || m.capcode,
            labels: [type || 'Page'],
            receptions: [pageOf(m)],
            source: 'pager',
            incidentKey: key,
            pagerType: type,
            location: locationOf(m),
          });
          if (jobId) made += 1;
          log.info({ fleet: p.fleet_id, preset: p.id, capcode: m.capcode, type, jobId }, 'fleet pager job');
        } catch (err) {
          log.error({ err: (err as Error).message, preset: p.id }, 'fleet pager job failed');
        }
      }
    }
  } catch (err) {
    log.error({ err: (err as Error).message }, 'fleet pager jobs: tick failed');
  } finally {
    running = false;
  }
  return made;
}
