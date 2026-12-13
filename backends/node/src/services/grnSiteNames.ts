// GRN reference names for P25 sites, keyed by RFSS and site.
//
// A site's friendly name normally comes from node_site_snapshots.channel_name,
// the sdrtrunk channel a feeder node has programmed for it. A site no node has
// a channel for never gets one, so the Data views fell back to a bare
// "R3 S116". The grn_sites table (owner-editable, seeded from
// data/nswpsn/NSW GRN Version 1.json) already knows every site: its
// "GRN Site ID #" is "<rfss>-<site>" zero-padded to three digits, so
// R3 S116 = "003-116". This module turns that table into a fallback name map.
//
// Names in the dataset are long addresses ("Vodafone Telstra Site via Jacky
// Bulbin Rd Mororo WOOMBAH"), so each site gets a short label (the town, which
// the dataset writes in capitals) plus the full name for a tooltip.
import type { Pool } from 'pg';
import { log } from '../lib/log.js';

export interface GrnSiteName {
  /** Short label for lists, e.g. "WOOMBAH". */
  short: string;
  /** The dataset's full NAME, for tooltips. */
  full: string;
}

/**
 * Every "<rfss>-<site>" id in a GRN Site ID # field, as [rfss, site] pairs.
 * The field is free text and can hold more than one id, e.g.
 * "001-031 & 001-049 (Hidden Host)". Exported for tests.
 */
export function parseGrnSiteIds(raw: unknown): Array<[number, number]> {
  if (typeof raw !== 'string') return [];
  const out: Array<[number, number]> = [];
  for (const m of raw.matchAll(/\b(\d{3})-(\d{3})\b/g)) {
    out.push([Number(m[1]), Number(m[2])]);
  }
  return out;
}

const STATE_TAIL = /(?:[\s,]+(?:NSW|ACT|VIC|QLD))?(?:\s+\d{4})?[\s,]*$/i;

/** Trailing run of capitalised words (the town), de-duplicated, or null. */
function trailingCaps(s: string): string | null {
  const m = /((?:\b[A-Z][A-Z'.-]*[A-Z.]\b[\s,-]*)+)$/.exec(s);
  if (!m || !m[1]) return null;
  const words: string[] = [];
  for (const w of m[1].split(/[\s,-]+/)) {
    if (w && words[words.length - 1] !== w) words.push(w);
  }
  const label = words.join(' ');
  return label.replace(/[^A-Z]/g, '').length >= 3 ? label : null;
}

/**
 * Short list label for a GRN site name. Exported for tests.
 *   "Vodafone Telstra Site via Jacky Bulbin Rd Mororo WOOMBAH" → "WOOMBAH"
 *   "Police Site Castle Circuit UMINA NSW 2257"                  → "UMINA"
 *   "WIRRINYA NSW 2871 \tAxicom … Rd"                             → "WIRRINYA"
 *   "… Hill End Road \tSallys Flat NSW"                           → "Sallys Flat"
 * Names with no capitalised town are kept whole, cut to 32 characters.
 */
export function grnShortName(raw: string): string {
  const flat = raw.replace(/[\s ]+/g, ' ').trim();
  const noParens = flat.replace(/\([^)]*\)/g, ' ').replace(/\s+/g, ' ').trim();

  // 1. Town in capitals at the end, after dropping "NSW 2xxx".
  const tail = trailingCaps(noParens.replace(STATE_TAIL, '').trim());
  if (tail) return tail;

  // 2. Town in capitals just before a state, e.g. "WIRRINYA NSW 2871 …".
  const st = /^(.*?)[\s,]+(?:NSW|ACT|VIC|QLD)\b/.exec(noParens);
  if (st && st[1]) {
    const before = trailingCaps(st[1]);
    if (before) return before;
  }

  // 3. The dataset often puts the suburb after a tab.
  const tabs = raw.split('\t');
  if (tabs.length > 1) {
    const last = (tabs[tabs.length - 1] ?? '').replace(/[\s ]+/g, ' ').replace(STATE_TAIL, '').trim();
    if (last && last.length <= 32) return last;
  }

  return noParens.length <= 32 ? noParens : `${noParens.slice(0, 31).trimEnd()}…`;
}

/** Build the "rfss:site" → name map from grn_sites rows. Exported for tests. */
export function buildGrnSiteNameMap(rows: Array<{ data: Record<string, unknown> | null }>): Map<string, GrnSiteName> {
  const map = new Map<string, GrnSiteName>();
  for (const row of rows) {
    const d = row.data ?? {};
    const rawName = Array.isArray(d['NAME']) ? (d['NAME'] as unknown[]).join(' ') : d['NAME'];
    if (typeof rawName !== 'string' || !rawName.trim()) continue;
    const full = rawName.replace(/[\s ]+/g, ' ').trim();
    const entry: GrnSiteName = { short: grnShortName(rawName), full };
    for (const [rfss, site] of parseGrnSiteIds(d['GRN Site ID #'])) {
      const key = `${rfss}:${site}`;
      // First row wins, so a duplicate id later in the table can't flip a
      // name between reloads.
      if (!map.has(key)) map.set(key, entry);
    }
  }
  return map;
}

/** Load the GRN fallback names. Never throws: an empty map on failure. */
export async function loadGrnSiteNames(pool: Pool): Promise<Map<string, GrnSiteName>> {
  try {
    const r = await pool.query<{ data: Record<string, unknown> | null }>(
      'SELECT data FROM grn_sites ORDER BY id',
    );
    return buildGrnSiteNameMap(r.rows);
  } catch (err) {
    log.warn({ err }, 'grnSiteNames: failed to load grn_sites');
    return new Map();
  }
}
