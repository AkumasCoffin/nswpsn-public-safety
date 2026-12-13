/**
 * Pager filter choices, shared by the dashboard's pager preset editor and the
 * public /logs page:
 *
 *   pagerCapcodeList()     every capcode Pagermon knows (pager_capcode_aliases,
 *                          synced by capcodeAliasSync.ts) over the operator's
 *                          exported CSV, with alias and agency.
 *   pagerFilterOptions()   incident types and agencies seen in archived pages
 *                          over a window, with counts (distinct messages),
 *                          plus every agency Pagermon tags a capcode with.
 *
 * Agencies are normalised to the codes the pager feed carries (NSWRFS, FRNSW,
 * NSWAS, SES, POLICE, VRA) so they line up with the archive's category column
 * and the bot's agency filter; any other tag (a stray Pagermon agency) is
 * left out. Capcodes are normalised (leading zeros
 * stripped), the same key the history filter and the bot compare on.
 */
import type { Pool } from 'pg';
import { log } from '../lib/log.js';
import { knownAgencyCode } from '../lib/pagerAgency.js';
import { learnedAliasMap } from './capcodeAliasSync.js';
import { capcodeAliases } from '../api/node-data.js';

export interface PagerCapcodeEntry {
  capcode: string;
  alias: string;
  agency: string | null;
}

export interface FacetCount {
  value: string;
  count: number;
}

export interface PagerFilterOptions {
  types: FacetCount[];
  agencies: FacetCount[];
}

export async function pagerCapcodeList(pool: Pool | null): Promise<PagerCapcodeEntry[]> {
  const merged = new Map<string, { alias: string; agency: string | null }>();
  try {
    for (const [k, v] of capcodeAliases()) merged.set(k, v);
  } catch (err) {
    log.debug({ err }, 'pager capcodes: CSV unavailable');
  }
  if (pool) for (const [k, v] of await learnedAliasMap(pool)) merged.set(k, v);
  return [...merged.entries()]
    .map(([capcode, v]) => ({
      capcode,
      alias: v.alias || '',
      agency: knownAgencyCode(v.agency ?? '') || null,
    }))
    .sort(
      (a, b) =>
        (a.agency ?? '~').localeCompare(b.agency ?? '~') ||
        a.alias.localeCompare(b.alias) ||
        a.capcode.localeCompare(b.capcode),
    );
}

/** Case/spacing-insensitive key for an incident type, as the bot and the
 *  history `type=` filter compare them. */
export function pagerTypeKey(v: string): string {
  return v.replace(/\s+/g, ' ').trim().toUpperCase();
}

/**
 * Types and agencies of pager messages archived between sinceSec and
 * untilSec (epoch seconds). Throws on a database error.
 */
export async function pagerFilterOptions(
  pool: Pool,
  sinceSec: number,
  untilSec: number,
): Promise<PagerFilterOptions> {
  const client = await pool.connect();
  let typeRows: { v: string; n: string }[];
  let agencyRows: { v: string; n: string }[];
  try {
    await client.query('BEGIN');
    await client.query("SET LOCAL statement_timeout = '15s'");
    typeRows = (
      await client.query<{ v: string; n: string }>(
        `SELECT btrim(data->>'type') AS v, count(DISTINCT source_id) AS n
           FROM archive_misc
          WHERE source = 'pager'
            AND fetched_at >= to_timestamp($1) AND fetched_at <= to_timestamp($2)
            AND coalesce(btrim(data->>'type'), '') <> ''
          GROUP BY 1
          ORDER BY 2 DESC, 1
          LIMIT 300`,
        [sinceSec, untilSec],
      )
    ).rows;
    agencyRows = (
      await client.query<{ v: string; n: string }>(
        `SELECT category AS v, count(DISTINCT source_id) AS n
           FROM archive_misc
          WHERE source = 'pager'
            AND fetched_at >= to_timestamp($1) AND fetched_at <= to_timestamp($2)
            AND coalesce(category, '') <> ''
          GROUP BY 1`,
        [sinceSec, untilSec],
      )
    ).rows;
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
  let aliasAgencies: string[] = [];
  try {
    const r = await pool.query<{ agency: string }>(
      "SELECT DISTINCT agency FROM pager_capcode_aliases WHERE coalesce(agency, '') <> ''",
    );
    aliasAgencies = r.rows.map((row) => row.agency);
  } catch (err) {
    log.debug({ err }, 'pager filter options: alias agencies unavailable');
  }
  return buildPagerFilterOptions(typeRows, agencyRows, aliasAgencies);
}

/** Pure part of pagerFilterOptions: merge spellings, normalise agencies, sort. */
export function buildPagerFilterOptions(
  typeRows: readonly { v: string; n: string | number }[],
  agencyRows: readonly { v: string; n: string | number }[],
  aliasAgencies: readonly string[],
): PagerFilterOptions {
  // The same type spelled differently (case/spacing) is one choice, under
  // its most common spelling (rows arrive most common first).
  const types = new Map<string, FacetCount>();
  for (const row of typeRows) {
    const key = pagerTypeKey(row.v);
    if (!key) continue;
    const cur = types.get(key);
    if (cur) cur.count += Number(row.n) || 0;
    else types.set(key, { value: row.v.replace(/\s+/g, ' ').trim(), count: Number(row.n) || 0 });
  }
  const agencies = new Map<string, number>();
  for (const row of agencyRows) {
    const a = knownAgencyCode(row.v);
    if (a) agencies.set(a, (agencies.get(a) ?? 0) + (Number(row.n) || 0));
  }
  for (const raw of aliasAgencies) {
    const a = knownAgencyCode(raw);
    if (a && !agencies.has(a)) agencies.set(a, 0);
  }
  const byCount = (a: FacetCount, b: FacetCount) => b.count - a.count || a.value.localeCompare(b.value);
  return {
    types: [...types.values()].sort(byCount),
    agencies: [...agencies.entries()].map(([value, count]) => ({ value, count })).sort(byCount),
  };
}
