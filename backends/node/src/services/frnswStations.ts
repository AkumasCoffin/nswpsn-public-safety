/**
 * FRNSW station reference — station number, capcode and GPS for every Fire and
 * Rescue NSW station.
 *
 * Why this exists: an FRNSW pager message (`FRINC TYPE: AFA TURNOUT: 88 INC:
 * 184254-18092026`) pages the STATION, not the incident, and carries no
 * coordinates. To put it on the map we place it at the station that turned
 * out. That is a station location, never an incident location, and every
 * consumer (map, Discord) must say so.
 *
 * Source of truth is assets/frnsw-stations.json, scraped from the public FRNSW
 * station index (see its `source` / `retrieved` fields). Capcode rule:
 * "1" + 3-digit station number + "11" (Penrith 086 -> 108611); Pagermon stores
 * it zero-padded to 7 digits (0108611).
 */
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { log } from '../lib/log.js';

export interface FrnswStation {
  station: string; // 3-digit, zero-padded ("086")
  name: string; // "Penrith Fire Station"
  zone: string; // "MW1"
  roster: string; // Permanent | Retained | Both
  capcode: string; // "108611"
  pagermonAddress: string; // "0108611"
  alias: string; // "Penrith Fire Station - MW1"
  lat: number;
  lng: number;
  address: string;
  url: string;
}

const HERE = path.dirname(fileURLToPath(import.meta.url));
// dist/services → dist/assets (prod build), src/services → <backend>/assets (tsx).
const CANDIDATES = [
  path.resolve(HERE, '../assets/frnsw-stations.json'),
  path.resolve(HERE, '../../assets/frnsw-stations.json'),
];

let byNumber: Map<number, FrnswStation> | null = null;
let byCapcode: Map<string, FrnswStation> | null = null;

function load(): void {
  if (byNumber && byCapcode) return;
  byNumber = new Map();
  byCapcode = new Map();
  for (const p of CANDIDATES) {
    try {
      const doc = JSON.parse(readFileSync(p, 'utf8')) as { stations?: FrnswStation[] };
      for (const s of doc.stations ?? []) {
        byNumber.set(Number(s.station), s);
        byCapcode.set(s.capcode, s);
      }
      log.info({ stations: byNumber.size }, 'loaded FRNSW station list');
      return;
    } catch {
      /* try next candidate */
    }
  }
  log.error(`frnsw-stations.json not found in: ${CANDIDATES.join(', ')}`);
}

/** Station by its number (88, "088" and "88" all work). */
export function frnswStationByNumber(num: number | string): FrnswStation | null {
  load();
  const n = typeof num === 'number' ? num : Number(String(num).trim());
  if (!Number.isInteger(n)) return null;
  return byNumber!.get(n) ?? null;
}

/** Station whose pager group a capcode is (0108611 / 108611 → Penrith). */
export function frnswStationByCapcode(capcode: string): FrnswStation | null {
  load();
  const c = String(capcode ?? '').trim().replace(/^0+/, '');
  if (!c) return null;
  return byCapcode!.get(c) ?? null;
}

export interface StationLocation {
  station: FrnswStation;
  /** Where the station came from: the TURNOUT number in the body, or the capcode. */
  via: 'turnout' | 'capcode';
}

/**
 * The station an FRNSW page should be pinned at. The body's `TURNOUT: N` is the
 * responding station and wins (Ingleburn's capcode also receives Macquarie
 * Fields' turnouts); the paged capcode's own station is the fallback.
 */
export function frnswStationForPage(message: string, capcode: string): StationLocation | null {
  const m = (message || '').match(/\bTURNOUT:\s*(\d{1,3})\b/i);
  if (m?.[1]) {
    const s = frnswStationByNumber(m[1]);
    if (s) return { station: s, via: 'turnout' };
  }
  const s = frnswStationByCapcode(capcode);
  return s ? { station: s, via: 'capcode' } : null;
}
