/**
 * IronSights' Australian Data Breach Tracker — data breaches, ransomware and
 * extortion cases affecting Australian organisations, each reviewed by
 * IronSights before it is published.
 *
 * Upstream is one public RSS 2.0 feed. Measured 2026-12-12: 60 items going
 * back about six weeks, newest first, rebuilt a few times a day. Every item
 * carries the same pieces, and they are parsed out of the text rather than
 * guessed at:
 *
 *   <title>       "<organisation> — <Status>"
 *   <category>    twice: the sector ("Healthcare") and the status in lower
 *                 case ("confirmed"). The status category is what is read;
 *                 the title suffix is the fallback.
 *   <description> a summary paragraph, a blank line, then one line of
 *                 "Sector: … · Threat actor: … · Type: … · Affected: … ·
 *                 Source: …". Sector, Type and Source were on all 60 items;
 *                 Threat actor on 56 and Affected on 25, so both are optional.
 *   <guid>        "breach:<uuid>", stable per breach.
 *   <link>        the tracker page itself on 53 of 60; IronSights' own
 *                 "what to do" article for the few big ones.
 *   <pubDate>     a date at midnight UTC, no time of day.
 *
 * Statuses seen: confirmed (41), investigating (11), claimed (8). Claimed
 * means a threat actor says so and the organisation has not confirmed it, so
 * the live page groups by status rather than mixing them. An unknown status
 * passes through as written; it is never dropped.
 *
 * Archived as source `breach` (archive_misc), one row per breach keyed by its
 * uuid. The poll hands every item to the archive writer, which only inserts a
 * row when the item's data hash differs from the stored one, so a breach is
 * written when it first appears and again each time IronSights edits it (a
 * claim confirmed, the affected count revised, the summary rewritten). The
 * logs page lists the latest of each and shows the earlier versions as its
 * "Previous Updates". The rows have no position, so no state.
 */
import { fetchText } from './shared/http.js';
import { parseXml, asArray, textOf, textValue, type XmlNode } from './shared/xml.js';
import { config } from '../config.js';
import { registerSource } from '../services/sourceRegistry.js';
import { liveStore } from '../store/live.js';
import { parseRssDate } from './news.js';
import type { ArchiveRow } from '../store/archive.js';

export const BREACHES_FEED_URL = 'https://ironsights.com.au/australian-data-breach-tracker/feed.xml';
export const BREACHES_TRACKER_URL = 'https://ironsights.com.au/australian-data-breach-tracker';

/** LiveStore key. */
export const BREACHES_SOURCE = 'data_breaches';
/** Canonical archive `source` value — see filterCache and dataHistoryQuery. */
export const BREACHES_ARCHIVE_SOURCE = 'breach';

export interface Breach {
  /** The uuid out of the feed's `breach:<uuid>` guid. */
  id: string;
  /** The organisation, from the title with its " — Status" suffix removed. */
  organisation: string;
  /** Lower case: confirmed, investigating, claimed, or whatever the feed says. */
  status: string;
  sector: string;
  threat_actor: string;
  type: string;
  affected: string;
  /** Who IronSights cites, as written ("ABC News; Woolworths ASX statements"). */
  sources: string;
  summary: string;
  link: string;
  /** ISO 8601 (UTC). The feed gives a date only, at midnight UTC. */
  published: string;
  /** The same, unix seconds; 0 when the feed's date cannot be read. */
  published_unix: number;
}

export interface BreachesSnapshot {
  items: Breach[];
  count: number;
  /** Items per status. */
  status_counts: Record<string, number>;
  /** The feed's own lastBuildDate, ISO 8601; '' when it has none. */
  feed_updated: string;
  fetched_at: string;
}

const EMPTY: BreachesSnapshot = {
  items: [],
  count: 0,
  status_counts: {},
  feed_updated: '',
  fetched_at: new Date(0).toISOString(),
};

/** The labels on the description's last line, as IronSights writes them. */
const FIELD_KEYS: Record<string, keyof Breach> = {
  sector: 'sector',
  'threat actor': 'threat_actor',
  type: 'type',
  affected: 'affected',
  source: 'sources',
};

/**
 * Split the description into its summary and the labelled fields. The field
 * line is split only before a known label, so a " · " inside a value (none
 * seen yet) cannot cut it short.
 */
export function parseDescription(raw: string): {
  summary: string;
  fields: Partial<Record<keyof Breach, string>>;
} {
  const text = raw.replace(/\r\n/g, '\n').trim();
  const fields: Partial<Record<keyof Breach, string>> = {};
  const m = /(?:^|\n)\s*(Sector:[^\n]*)\s*$/.exec(text);
  if (!m || m.index === undefined) return { summary: text.replace(/\s+/g, ' '), fields };
  const summary = text.slice(0, m.index).replace(/\s+/g, ' ').trim();
  const labels = Object.keys(FIELD_KEYS).map((k) => k.replace(' ', '\\s+')).join('|');
  const parts = (m[1] ?? '').split(new RegExp(`\\s+·\\s+(?=(?:${labels}):)`, 'i'));
  for (const part of parts) {
    const i = part.indexOf(':');
    if (i < 0) continue;
    const key = FIELD_KEYS[part.slice(0, i).trim().toLowerCase().replace(/\s+/g, ' ')];
    const value = part.slice(i + 1).trim();
    if (key && value) fields[key] = value;
  }
  return { summary, fields };
}

const STATUS_WORDS = /\s+[—–-]\s+([A-Za-z][A-Za-z ]*)$/;

export function parseItem(item: XmlNode): Breach | null {
  const title = textOf(item, 'title').trim();
  if (!title) return null;

  const categories = asArray(item['category'] as unknown).map((c) => textValue(c).trim()).filter(Boolean);
  const suffix = STATUS_WORDS.exec(title);
  const organisation = suffix ? title.slice(0, suffix.index).trim() : title;
  // The status category is all lower case; the sector is capitalised.
  const statusCat = categories.find((c) => c === c.toLowerCase() && /^[a-z ]+$/.test(c));
  const status = (statusCat || (suffix?.[1] ?? '')).trim().toLowerCase() || 'unknown';

  const { summary, fields } = parseDescription(textOf(item, 'description'));
  const sector = fields.sector || categories.find((c) => c !== statusCat) || '';

  const guid = textOf(item, 'guid').trim();
  const id = guid.replace(/^breach:/, '') || `${organisation}|${textOf(item, 'pubDate')}`;
  const link = textOf(item, 'link').trim();
  const unix = parseRssDate(textOf(item, 'pubDate'));

  return {
    id,
    organisation,
    status,
    sector,
    threat_actor: fields.threat_actor ?? '',
    type: fields.type ?? '',
    affected: fields.affected ?? '',
    sources: fields.sources ?? '',
    summary,
    link: /^https:\/\//.test(link) ? link : BREACHES_TRACKER_URL,
    published: unix ? new Date(unix * 1000).toISOString() : '',
    published_unix: unix,
  };
}

export function parseFeed(xml: string, now = Date.now()): BreachesSnapshot {
  const doc = parseXml(xml);
  const channel = (doc['rss'] as XmlNode | undefined)?.['channel'] as XmlNode | undefined;
  if (!channel) throw new Error('breaches: not an RSS feed');
  const items: Breach[] = [];
  const seen = new Set<string>();
  for (const it of asArray(channel['item'] as XmlNode[] | undefined)) {
    const b = parseItem(it);
    if (!b || seen.has(b.id)) continue;
    seen.add(b.id);
    items.push(b);
  }
  items.sort((a, b) => b.published_unix - a.published_unix);
  const status_counts: Record<string, number> = {};
  for (const b of items) status_counts[b.status] = (status_counts[b.status] ?? 0) + 1;
  const built = parseRssDate(textOf(channel, 'lastBuildDate'));
  return {
    items,
    count: items.length,
    status_counts,
    feed_updated: built ? new Date(built * 1000).toISOString() : '',
    fetched_at: new Date(now).toISOString(),
  };
}

export async function fetchBreaches(): Promise<BreachesSnapshot> {
  if (config.BREACHES_DISABLED) return { ...EMPTY, fetched_at: new Date().toISOString() };
  const xml = await fetchText(BREACHES_FEED_URL, { timeoutMs: 20_000 });
  return parseFeed(xml);
}

/**
 * One archive row per breach. `data` holds nothing that moves between polls,
 * so the writer's hash dedup turns this into "write on first sight and on
 * each edit". `title` is what the logs page shows as the row's title.
 */
export function breachArchiveItems(data: unknown, fetched_at: number, source: string): ArchiveRow[] {
  const snap = data as BreachesSnapshot | null;
  if (!snap || !Array.isArray(snap.items)) return [];
  return snap.items.map((b) => ({
    source,
    source_id: b.id,
    fetched_at,
    source_timestamp_unix: b.published_unix || null,
    lat: null,
    lng: null,
    category: b.status,
    subcategory: b.sector || null,
    data: { ...b, title: b.organisation },
  }));
}

export default function register(): void {
  registerSource<BreachesSnapshot>({
    name: BREACHES_SOURCE,
    archiveSource: BREACHES_ARCHIVE_SOURCE,
    family: 'misc',
    // The feed changes a few times a day; 30 minutes is plenty.
    intervalMs: 30 * 60_000,
    fetch: fetchBreaches,
    archiveItems: breachArchiveItems,
  });
}

export function breachesSnapshot(): BreachesSnapshot {
  return liveStore.getData<BreachesSnapshot>(BREACHES_SOURCE) ?? EMPTY;
}
