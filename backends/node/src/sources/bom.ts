/**
 * BOM warnings: the Bureau's own land and marine warning feeds, one per state.
 *
 * Fifteen RSS files: land and marine for every state, and one for the ACT,
 * which has no coast. The state comes from the feed a warning is in, and so
 * does land/marine. The Bureau's combined per-state files (warnings_nsw.xml)
 * say neither, so they are not used.
 *
 * One warning can be in several files: NSW's coastal hazard and surf warnings
 * are in both its land and marine files, and the ACT file repeats NSW's. Each
 * is returned once, with every state it was listed for.
 */
import { createHash } from 'node:crypto';
import { log } from '../lib/log.js';
import { AU_STATES, type AuState } from '../lib/stateMask.js';
import { fetchText } from './shared/http.js';
import { asArray, parseXml, textOf } from './shared/xml.js';
import { registerSource } from '../services/sourceRegistry.js';
import { liveStore } from '../store/live.js';
import type { ArchiveRow } from '../store/archive.js';

export type BomCategory = 'land' | 'marine';
export type BomSeverity = 'severe' | 'warning' | 'watch' | 'advice' | 'info';

export interface BomFeed {
  state: AuState;
  category: BomCategory;
  url: string;
}

const feed = (state: AuState, category: BomCategory, file: string): BomFeed => ({
  state,
  category,
  url: `https://www.bom.gov.au/fwo/${file}.xml`,
});

export const BOM_FEEDS: readonly BomFeed[] = [
  feed('NSW', 'marine', 'IDZ00068.warnings_marine_nsw'),
  feed('VIC', 'marine', 'IDZ00073.warnings_marine_vic'),
  feed('QLD', 'marine', 'IDZ00070.warnings_marine_qld'),
  feed('WA', 'marine', 'IDZ00074.warnings_marine_wa'),
  feed('SA', 'marine', 'IDZ00071.warnings_marine_sa'),
  feed('TAS', 'marine', 'IDZ00072.warnings_marine_tas'),
  feed('NT', 'marine', 'IDZ00069.warnings_marine_nt'),
  feed('NSW', 'land', 'IDZ00061.warnings_land_nsw'),
  feed('ACT', 'land', 'IDZ00085.warnings_act'),
  feed('VIC', 'land', 'IDZ00066.warnings_land_vic'),
  feed('QLD', 'land', 'IDZ00063.warnings_land_qld'),
  feed('WA', 'land', 'IDZ00067.warnings_land_wa'),
  feed('SA', 'land', 'IDZ00064.warnings_land_sa'),
  feed('TAS', 'land', 'IDZ00065.warnings_land_tas'),
  feed('NT', 'land', 'IDZ00062.warnings_land_nt'),
];

export interface BomWarning {
  title: string;
  type: string;
  category: BomCategory;
  /** The state it was issued for; the first of `states`. */
  state: AuState;
  /** Every state whose feed lists it. More than one only for NSW with the ACT. */
  states: AuState[];
  // Title-derived warning classification (Flood / Severe Weather / Wind /
  // Thunderstorm / …). This is the user-facing "subtype" the dashboard
  // chips show and the Discord bot filters on (subtype_filters[bom_*]),
  // so it MUST equal the archive `subcategory` written in bomArchiveItems.
  // The labels are listed for the dashboard in shared/alert-catalog.json.
  warningType: string;
  severity: BomSeverity;
  description: string;
  area: string;
  issued: string;
  expiry: string;
  link: string;
  source: 'bom';
}

export interface BomFeedStatus {
  state: AuState;
  category: BomCategory;
  /** When the feed was last read (ISO 8601), or null if it has not been. */
  updatedAt: string | null;
}

export interface BomSnapshot {
  warnings: BomWarning[];
  count: number;
  counts: { land: number; marine: number };
  feeds: BomFeedStatus[];
}

export function getBomSeverity(title: string): BomSeverity {
  const t = (title || '').toLowerCase();
  if (t.includes('severe') || t.includes('emergency') || t.includes('extreme'))
    return 'severe';
  if (t.includes('warning')) return 'warning';
  if (t.includes('watch')) return 'watch';
  if (t.includes('advice') || t.includes('summary')) return 'advice';
  return 'info';
}

interface BomItem {
  title: string;
  link: string;
  issued: string;
  description: string;
}

/** The items of one feed. Throws on anything that is not one of the feeds. */
export function parseBomFeed(xml: string): BomItem[] {
  const channel = (parseXml(xml) as { rss?: { channel?: unknown } } | null)?.rss?.channel;
  // A block page or an outage notice must not read as "no warnings".
  if (!channel || typeof channel !== 'object') throw new Error('bom: not a warnings feed');
  const items: BomItem[] = [];
  for (const item of asArray((channel as Record<string, unknown>)['item'])) {
    // Titles arrive with line breaks and indenting inside them.
    const title = textOf(item, 'title').replace(/\s+/g, ' ').trim();
    if (!title) continue;
    items.push({
      title,
      link: textOf(item, 'link').trim(),
      issued: textOf(item, 'pubDate'),
      description: textOf(item, 'description'),
    });
  }
  return items;
}

/** What each feed last held, so one that fails keeps its warnings for a while. */
const lastRead = new Map<string, { at: number; items: BomItem[] }>();
/** After this long without a good read, a feed's old warnings are dropped. */
const KEEP_MS = 30 * 60_000;
/** How many feeds are asked for at once. */
const AT_ONCE = 5;

/** Tests only. */
export function _resetBomFeeds(): void {
  lastRead.clear();
}

/**
 * Marine products that are in the land files too. Only matters while a
 * state's marine feed cannot be read; otherwise that feed says so itself.
 */
const MARINE_PRODUCT = /\b(marine wind|hazardous surf|coastal hazard)\b/i;

const stateOrder = (s: AuState): number => AU_STATES.indexOf(s);

export async function fetchBom(): Promise<BomSnapshot> {
  const failed: string[] = [];
  let firstError: unknown;
  for (let i = 0; i < BOM_FEEDS.length; i += AT_ONCE) {
    await Promise.all(
      BOM_FEEDS.slice(i, i + AT_ONCE).map(async (f) => {
        try {
          const items = parseBomFeed(
            await fetchText(f.url, { headers: { 'User-Agent': 'Mozilla/5.0' } }),
          );
          lastRead.set(f.url, { at: Date.now(), items });
        } catch (err) {
          firstError ??= err;
          failed.push(`${f.state} ${f.category}`);
        }
      }),
    );
  }
  // Nothing read at all is a failed poll: the poller backs off and the last
  // snapshot stands.
  if (failed.length === BOM_FEEDS.length) throw firstError;
  if (failed.length) {
    log.warn({ failed, err: (firstError as Error)?.message }, 'bom: some warning feeds could not be read');
  }

  // Marine feeds are listed first, so a warning in both of a state's feeds is
  // met as marine and the land copy only adds to it.
  const byProduct = new Map<string, BomWarning>();
  const feeds: BomFeedStatus[] = [];
  const now = Date.now();
  for (const f of BOM_FEEDS) {
    const read = lastRead.get(f.url);
    feeds.push({
      state: f.state,
      category: f.category,
      updatedAt: read ? new Date(read.at).toISOString() : null,
    });
    if (!read || now - read.at > KEEP_MS) continue;
    for (const item of read.items) {
      // The link names the bulletin; the ACT's copy has the same one.
      const key = item.link || `${item.title.toLowerCase()}|${item.issued}`;
      const marine = f.category === 'marine' || MARINE_PRODUCT.test(item.title);
      const known = byProduct.get(key);
      if (known) {
        // The ACT feed lists NSW's coastal warnings too, for no coast of its own.
        const coastal = f.state === 'ACT' && known.category === 'marine';
        if (!coastal && !known.states.includes(f.state)) known.states.push(f.state);
        continue;
      }
      if (f.state === 'ACT' && marine) continue;
      const category: BomCategory = marine ? 'marine' : 'land';
      byProduct.set(key, {
        title: item.title,
        type: category,
        category,
        state: f.state,
        states: [f.state],
        warningType: extractBomWarningType(item.title),
        severity: getBomSeverity(item.title),
        description: item.description,
        area: '',
        issued: item.issued,
        expiry: '',
        link: item.link,
        source: 'bom',
      });
    }
  }

  const warnings = [...byProduct.values()];
  const counts = { land: 0, marine: 0 };
  for (const w of warnings) {
    w.states.sort((a, b) => stateOrder(a) - stateOrder(b));
    w.state = w.states[0]!;
    counts[w.category] += 1;
  }
  return { warnings, count: warnings.length, counts, feeds };
}

/** Title wording -> warning type, first match wins. */
export const WARNING_TYPES: ReadonlyArray<readonly [string, string]> = [
  ['thunderstorm', 'Thunderstorm'],
  ['flood', 'Flood'],
  ['heatwave', 'Heatwave'],
  ['sheep graziers', 'Sheep Graziers'],
  ['fire weather', 'Fire Weather'],
  ['damaging wind', 'Damaging Winds'],
  ['coastal hazard', 'Coastal Hazard'],
  ['hazardous surf', 'Surf'],
  ['surf warning', 'Surf'],
  ['wind warning summary', 'Wind'],
  ['marine wind', 'Wind'],
  ['gale warning', 'Gale'],
  ['storm warning', 'Storm'],
  ['cyclone', 'Cyclone'],
  ['tsunami', 'Tsunami'],
  ['blizzard', 'Blizzard'],
  ['frost', 'Frost'],
  ['heat', 'Heat'],
  ['dust', 'Dust'],
  ['bushfire', 'Bushfire'],
  ['avalanche', 'Avalanche'],
  ['severe weather', 'Severe Weather'],
  ['warning', 'Warning'],
];

/**
 * Mirror python's `_extract_bom_warning_type` (external_api_proxy.py:5457)
 * — pull a Wind/Flood/Thunderstorm/etc. label out of the warning title so
 * archive_misc rows carry a meaningful subcategory value the logs page
 * dropdown can group on. Order matters; specific patterns first.
 */
export function extractBomWarningType(title: string): string {
  const t = (title || '').toLowerCase();
  if (!t) return 'Warning';
  for (const [pat, label] of WARNING_TYPES) {
    // From the start of a word, or the Wheatbelt is a heat warning.
    if (new RegExp(`\\b${pat}`).test(t)) return label;
  }
  return 'Warning';
}

/**
 * Per-warning archive fan-out. The default extractor only handles
 * GeoJSON FeatureCollections / flat arrays, but the BOM snapshot is
 * `{ warnings, count, counts }` — without this override every poll
 * lands as a single "Unknown" wrapper row in archive_misc. Each
 * warning becomes its own row, with `source` split per-warning into
 * `bom_land` / `bom_marine` to match python's data_history values
 * (`external_api_proxy.py:4636`).
 */
function bomArchiveItems(
  data: unknown,
  fetched_at: number,
  _source: string,
): ArchiveRow[] {
  const snap = (data as BomSnapshot | null) ?? null;
  if (!snap || !Array.isArray(snap.warnings)) return [];
  const out: ArchiveRow[] = [];
  for (const w of snap.warnings) {
    if (!w || typeof w !== 'object') continue;
    const states = w.states ?? [];
    const perRowSource = w.category === 'marine' ? 'bom_marine' : 'bom_land';
    // ArchiveWriter.upsertLatestSidecar drops any row with a null/empty
    // source_id (archive.ts:474), so BOM warnings never landed in
    // archive_misc_latest. Derive a stable id per warning: prefer the
    // upstream link (the IDZ-prefixed BOM URL is unique per product),
    // fall back to a SHA-1 of title+area so reposts of the same warning
    // collapse onto the same sidecar row instead of accumulating.
    const sid =
      (w.link && w.link.trim()) ||
      'bom:' + createHash('sha1')
        .update(`${perRowSource}|${w.title || ''}|${w.area || ''}`)
        .digest('hex')
        .slice(0, 16);
    // A stored row has one state, so a warning for NSW and the ACT is kept
    // once for each: the logs' State filter has to find it under either.
    for (const state of states.length ? states : [null]) {
      out.push({
        source: perRowSource,
        source_id: state && state !== states[0] ? `${sid}#${state}` : sid,
        fetched_at,
        lat: null,
        lng: null,
        state,
        category: w.category,
        // Same value exposed as `warningType` on the live feed so the
        // dashboard chips, this catalogue dim, and the bot's subtype token
        // all agree. Fall back to recomputing for any warning that somehow
        // reached here without the field populated.
        subcategory: w.warningType || extractBomWarningType(w.title || ''),
        data: { ...w, ...(state ? { state } : {}), title: w.title || w.area || perRowSource },
      });
    }
  }
  return out;
}

export default function register(): void {
  registerSource<BomSnapshot>({
    name: 'bom_warnings',
    // Per-row source split (bom_land vs bom_marine) is handled inside
    // bomArchiveItems — no archiveSource override here. Python folds
    // legacy `bom_warning` into `bom_land` at read time
    // (external_api_proxy.py:1118), so older rows still surface.
    family: 'misc',
    // Fifteen files a poll, and the Bureau marks them good for ten minutes.
    intervalMs: 120_000,
    fetch: fetchBom,
    archiveItems: bomArchiveItems,
  });
}

export function bomSnapshot(): BomSnapshot {
  return (
    liveStore.getData<BomSnapshot>('bom_warnings') ?? {
      warnings: [],
      count: 0,
      counts: { land: 0, marine: 0 },
      feeds: [],
    }
  );
}
