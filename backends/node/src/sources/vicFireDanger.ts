/**
 * Victoria — fire danger ratings and total fire bans, by fire weather district.
 *
 * Read from the CFA's forecast RSS: one item per day, titled with its date,
 * holding a ban line and a rating line for each of the nine districts. When
 * that cannot be read, the same figures come from the `conditions` block of
 * the VicEmergency feed, which the poller already holds (vicEmergency.ts).
 *
 * Kept by date rather than as "today" and "tomorrow", and turned into those
 * when asked for: a read from 11:50 pm is still right at 12:10 am.
 */
import { fetchText } from './shared/http.js';
import { asArray, parseXml, textOf } from './shared/xml.js';
import { vicConditions } from './vicEmergency.js';
import { log } from '../lib/log.js';

const CFA_FDR_URL = 'https://www.cfa.vic.gov.au/cfa/rssfeed/tfbfdrforecast_rss.xml';

/** The names both feeds use, and external-data/boundaries/vic-fire-districts.geojson. */
export const VIC_FIRE_DISTRICTS = [
  'Central', 'East Gippsland', 'Mallee', 'North Central', 'North East',
  'Northern Country', 'South West', 'West and South Gippsland', 'Wimmera',
] as const;

interface DistrictDay {
  danger: string;
  /** Null when the feed does not say yes or no. */
  ban: boolean | null;
}
/** Melbourne date (YYYY-MM-DD) → district → its rating and ban. */
export type VicFireDays = Map<string, Map<string, DistrictDay>>;

export interface VicFireDangerRating {
  district: string;
  state: 'VIC';
  /** NONE (no rating), MODERATE, HIGH, EXTREME or CATASTROPHIC, as /api/rfs/fdr has them. */
  danger_today: string;
  danger_tomorrow: string;
  fire_ban_today: boolean | null;
  fire_ban_tomorrow: boolean | null;
}

export interface VicFireDanger {
  ratings: VicFireDangerRating[];
  /** Where these figures came from. */
  source: 'cfa' | 'vic_emergency';
  /** When that source was last read successfully (ISO 8601). */
  fetched_at: string;
}

const RATINGS = new Set(['MODERATE', 'HIGH', 'EXTREME', 'CATASTROPHIC']);
const rating = (v: unknown): string => {
  const s = String(v ?? '').trim().toUpperCase();
  return RATINGS.has(s) ? s : 'NONE';
};
const ban = (v: unknown): boolean | null => {
  const s = String(v ?? '').trim();
  return /^yes\b/i.test(s) ? true : /^no\b/i.test(s) ? false : null;
};

const melbourneDate = (ms: number): string =>
  new Intl.DateTimeFormat('en-CA', { timeZone: 'Australia/Melbourne', year: 'numeric', month: '2-digit', day: '2-digit' }).format(ms);

const MONTHS = ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september', 'october', 'november', 'december'];

/** "Tuesday, 29 December 2026" → "2026-12-29"; '' when it is not a date. */
function titleDate(title: string): string {
  const m = /(\d{1,2})\s+([a-z]+)\s+(\d{4})/i.exec(title);
  const month = m ? MONTHS.indexOf(m[2]!.toLowerCase()) + 1 : 0;
  return m && month ? `${m[3]}-${String(month).padStart(2, '0')}-${m[1]!.padStart(2, '0')}` : '';
}

/** The CFA feed's days. Every line is "District: value"; the ban lines come first. */
export function parseCfaForecast(xml: string): VicFireDays {
  const rss = parseXml(xml)['rss'] as Record<string, unknown> | undefined;
  const channel = rss?.['channel'] as Record<string, unknown> | undefined;
  const days: VicFireDays = new Map();
  for (const item of asArray(channel?.['item']) as Array<Record<string, unknown>>) {
    const date = titleDate(textOf(item, 'title'));
    if (!date) continue;
    const [bans = '', ratings = ''] = textOf(item, 'description').split(/Fire Danger Ratings/i);
    const lines = (html: string): Map<string, string> => {
      const out = new Map<string, string>();
      for (const line of html.replace(/<[^>]*>/g, '\n').split('\n')) {
        const at = line.indexOf(':');
        if (at > 0) out.set(line.slice(0, at).trim().toLowerCase(), line.slice(at + 1).trim());
      }
      return out;
    };
    const banLines = lines(bans);
    const ratingLines = lines(ratings);
    const day = new Map<string, DistrictDay>();
    for (const d of VIC_FIRE_DISTRICTS) {
      const key = d.toLowerCase();
      if (!banLines.has(key) && !ratingLines.has(key)) continue;
      day.set(d, { danger: rating(ratingLines.get(key)), ban: ban(banLines.get(key)) });
    }
    if (day.size) days.set(date, day);
  }
  return days;
}

/** The same out of VicEmergency's `properties.conditions`. */
export function parseVicConditions(conditions: unknown): VicFireDays {
  const days: VicFireDays = new Map();
  const forecasts = (conditions as { forecasts?: unknown } | null)?.forecasts;
  for (const f of (Array.isArray(forecasts) ? forecasts : []) as Array<Record<string, unknown> | null>) {
    // Midnight in Melbourne, written in UTC.
    const at = Date.parse(String(f?.['date'] ?? ''));
    if (!Number.isFinite(at)) continue;
    const fdr = (f?.['fdr'] ?? {}) as Record<string, unknown>;
    const tfb = (f?.['tfb'] ?? {}) as Record<string, unknown>;
    const day = new Map<string, DistrictDay>();
    for (const d of VIC_FIRE_DISTRICTS) {
      if (d in fdr || d in tfb) day.set(d, { danger: rating(fdr[d]), ban: ban(tfb[d]) });
    }
    if (day.size) days.set(melbourneDate(at), day);
  }
  return days;
}

/** Today and tomorrow for every district, or null unless today is there for all nine. */
function ratingsFrom(days: VicFireDays, now: number): VicFireDangerRating[] | null {
  const date = melbourneDate(now);
  const today = days.get(date);
  // The next calendar date, not now + 24 h, which daylight saving can put wrong.
  const tomorrow = days.get(new Date(Date.parse(`${date}T00:00:00Z`) + 86_400_000).toISOString().slice(0, 10));
  if (!today || VIC_FIRE_DISTRICTS.some((d) => !today.has(d))) return null;
  return VIC_FIRE_DISTRICTS.map((d) => ({
    district: d,
    state: 'VIC' as const,
    danger_today: today.get(d)!.danger,
    danger_tomorrow: tomorrow?.get(d)?.danger ?? 'NONE',
    fire_ban_today: today.get(d)!.ban,
    fire_ban_tomorrow: tomorrow?.get(d)?.ban ?? null,
  }));
}

/** As for the RFS (rfs.ts): one read per ten minutes, a failed one retried after a minute. */
const TTL_MS = 10 * 60_000;
const RETRY_MS = 60_000;
let good: { days: VicFireDays; at: number } | null = null;
let failedAt = 0;
let inFlight: Promise<void> | null = null;

async function refresh(): Promise<void> {
  const now = Date.now();
  if ((good && now - good.at < TTL_MS) || now - failedAt < RETRY_MS) return;
  inFlight ??= (async () => {
    try {
      const xml = await fetchText(CFA_FDR_URL, { timeoutMs: 15_000, headers: { 'User-Agent': 'Mozilla/5.0' } });
      const days = parseCfaForecast(xml);
      if (!ratingsFrom(days, Date.now())) throw new Error('the CFA feed does not have today for every district');
      good = { days, at: Date.now() };
    } catch (err) {
      failedAt = Date.now();
      log.warn({ err: (err as Error).message }, 'vic fire danger: CFA read failed');
    } finally {
      inFlight = null;
    }
  })();
  await inFlight;
}

/**
 * The CFA's figures while they are fresh, else whichever source was read last.
 * Throws when neither has today.
 */
export async function vicFireDanger(): Promise<VicFireDanger> {
  await refresh();
  const now = Date.now();
  const cfa = good && { source: 'cfa' as const, at: good.at, days: good.days };
  const held = vicConditions();
  const backup = held && { source: 'vic_emergency' as const, at: held.at, days: parseVicConditions(held.conditions) };
  const order = cfa && now - cfa.at < TTL_MS
    ? [cfa]
    : [cfa, backup].filter((s) => s !== null).sort((a, b) => b.at - a.at);
  for (const s of order) {
    const ratings = ratingsFrom(s.days, now);
    if (ratings) return { ratings, source: s.source, fetched_at: new Date(s.at).toISOString() };
  }
  throw new Error('vic fire danger: no source has today');
}

/** Test seam. */
export function _resetVicFireDanger(): void {
  good = null;
  failedAt = 0;
  inFlight = null;
}
