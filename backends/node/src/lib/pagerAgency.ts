/**
 * Pager agency normalisation, shared by the pager source (sources/pager.ts)
 * and the preset filter validator. Kept dependency-free so the validator can
 * use it without pulling in the source's registration side effects. The bot
 * mirrors it in discord-bot/pager_filters.py normalise_agency.
 */

/** Normalise a free-form agency string to a canonical NSW service code. */
export function normaliseAgency(a: string): string {
  const s = (a || '').trim();
  if (!s) return '';
  const u = s.toUpperCase();
  if (/RFS|RURAL FIRE/.test(u)) return 'NSWRFS';
  if (/FRNSW|FIRE\s*(?:&|AND)?\s*RESCUE|^FIRE$/.test(u)) return 'FRNSW';
  if (/AMBUL|NSWAS|PARAMED/.test(u)) return 'NSWAS';
  if (/\bSES\b|STATE EMERGENCY/.test(u)) return 'SES';
  if (/POLICE|NSWPF/.test(u)) return 'POLICE';
  if (/\bVRA\b|VOLUNTEER RESCUE/.test(u)) return 'VRA';
  return s;
}

/** The service codes normaliseAgency maps to. Anything else is a stray
 *  Pagermon tag (one capcode is tagged "Faulconbridge Brigade"), which the
 *  filter lists leave out rather than offer as an agency of its own. */
export const KNOWN_AGENCY_CODES: ReadonlySet<string> = new Set(['NSWRFS', 'FRNSW', 'NSWAS', 'SES', 'POLICE', 'VRA']);

/** normaliseAgency, upper-cased, or '' when it is not a known service code. */
export function knownAgencyCode(a: string): string {
  const code = normaliseAgency(a).toUpperCase();
  return KNOWN_AGENCY_CODES.has(code) ? code : '';
}

/** Spellings older pager rows may carry for each canonical code (rows
 *  archived before a mapping existed keep Pagermon's own wording). The
 *  history filter sends these too, so an agency pick finds those rows. */
const AGENCY_SPELLINGS: Record<string, string[]> = {
  NSWRFS: ['RFS', 'Rural Fire Service', 'NSW Rural Fire Service'],
  FRNSW: ['Fire and Rescue NSW', 'Fire & Rescue NSW', 'FIRE'],
  NSWAS: ['Ambulance', 'NSW Ambulance'],
  SES: ['State Emergency Service', 'NSW SES'],
  POLICE: ['NSW Police', 'NSWPF'],
  VRA: ['Volunteer Rescue Association'],
};

/** The canonical codes of `values` plus their older spellings. */
export function expandAgencySpellings(values: readonly string[]): string[] {
  const out = new Set<string>();
  for (const v of values) {
    if (!v) continue;
    out.add(v);
    const code = normaliseAgency(v).toUpperCase();
    if (code) out.add(code);
    for (const s of AGENCY_SPELLINGS[code] ?? []) out.add(s);
  }
  return [...out];
}
