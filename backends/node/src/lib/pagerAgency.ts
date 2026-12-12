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
