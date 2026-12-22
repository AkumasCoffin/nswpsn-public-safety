/**
 * South Australia — CFS (country) and MFS (metropolitan) incidents.
 *
 * SA ESS publishes its dispatch feeds as JSON on data.eso.sa.gov.au:
 *
 *   /feeds/prod/cfs_current_incidents.json          country SA (nested)
 *   /prod/mfs/criimson/mfs_current_incidents.json   Adelaide metro (flat)
 *
 * The CFS feed moved in December 2026. The old criimson path now serves
 * the "File Unavailable" page, and the new one is a different shape:
 * nested objects (`incident.type`, `location.coordinates.lat`), an id
 * like "F2612200057" instead of a bare number, and a `messages` array in
 * place of Message / Message_link. The MFS feed did not move and is
 * still flat, so both shapes are read here; toSaFeature tells them apart.
 *
 * Two agencies rather than two feeds of one agency — the Country Fire
 * Service and the Metropolitan Fire Service are separate services the
 * way the RFS and Fire & Rescue NSW are, so each gets its own provider.
 *
 * PROPERTY NAMES ARE THE RFS ONES, deliberately — `alertLevel`,
 * `fireType`, `status`, `location`. archiveExtract promotes
 * category <- alertLevel and subcategory <- fireType generically, so
 * these get the same facets as every other agency for free.
 *
 * NEITHER FEED IS GEOJSON. An MFS record is a flat object whose position
 * is a STRING (`"Location": "-34.735,138.798"`); a CFS record carries
 * `location.coordinates` as two strings. Both are reshaped into a normal
 * Point FeatureCollection here so the frontend path is unchanged.
 *
 * THREE THINGS THE DATA DICTATES.
 *
 * 1. A missing file comes back as HTTP 200 with an HTML body — SA ESS
 *    serves "SA ESS - File Unavailable" rather than a 404. Trusting the
 *    status code would parse an error page as data. fetchJson throws on
 *    the parse, and the array check below catches anything that parses
 *    but is not a feed.
 * 2. The guid is namespaced per agency (sa:cfs:..., sa:mfs:...). The two
 *    used to share one dispatch sequence; CFS ids now look like
 *    "F2612200057" while MFS ones are still bare numbers, so they cannot
 *    meet, but the namespace stays so the archive never has to care.
 *    CFS guids changed format with the feed move, so a CFS incident
 *    archived before it does not join up with the same job after.
 * 3. Times are wall-clock with no offset, in a state that runs on the
 *    half hour. See adelaideIso().
 */
import { fetchJson } from './shared/http.js';
import { registerSource } from '../services/sourceRegistry.js';
import { liveStore } from '../store/live.js';

const CFS_URL = 'https://data.eso.sa.gov.au/feeds/prod/cfs_current_incidents.json';
const MFS_URL = 'https://data.eso.sa.gov.au/prod/mfs/criimson/mfs_current_incidents.json';

/** Which map layer a record belongs on. */
export type SaLayer = 'fire' | 'flood' | 'hazard';

/** Which of the two services published it. */
export type SaAgency = 'SACFS' | 'SAMFS';

export interface SaFeature {
  type: 'Feature';
  geometry: { type: 'Point'; coordinates: [number, number] };
  properties: {
    title: string;
    guid: string;
    status: string;
    location: string;
    /**
     * The Australian Warning System level, when a published warning is
     * attached ("Advice", "Watch and Act", "Emergency Warning"), else ''.
     */
    alertLevel: string;
    /** CFS only: what the attached warning says to do ("Leave Now"), else ''. */
    action: string;
    /**
     * SA's own incident level, "Level 1".."Level 3" — how big the job is,
     * not what the public has been told. Kept apart from alertLevel: every
     * job in both feeds is level 1, crashes and alarms included, so reading
     * it as a warning drew every SA pin as an Advice triangle.
     */
    incidentLevel: string;
    fireType: string;
    responsibleAgency: string;
    updated: string;
    updatedISO: string;
    layer: SaLayer;
    /** Fire ban district — "MOUNT LOFTY RANGES", "ADELAIDE METROPOLITAN". */
    district: string;
    /** CFS only: appliances and aircraft turned out to it. */
    resources: number | null;
    aircraft: number | null;
    /**
     * The same two counts as one line — "3 appliances, 1 aircraft", or ''
     * when nothing is turned out. Formatted here so the popup reads it
     * rather than rebuilding it: the singular/plural rule lived in both
     * places at once and only one copy would ever get fixed.
     */
    resourcesText: string;
    /** CFS only: the newest public update, when one has been written. */
    text: string;
    url: string;
    is_active: boolean;
    agency: SaAgency;
    source: 'sa_cfs' | 'sa_mfs';
  };
}

export interface SaSnapshot {
  type: 'FeatureCollection';
  features: SaFeature[];
  count: number;
}

const EMPTY: SaSnapshot = { type: 'FeatureCollection', features: [], count: 0 };

function asString(v: unknown): string {
  if (v === null || v === undefined) return '';
  if (typeof v === 'string') return v.trim();
  if (typeof v === 'number' || typeof v === 'boolean') return String(v);
  return '';
}

function tidy(v: unknown): string {
  return asString(v).replace(/\s+/g, ' ').trim();
}

function asInt(v: unknown): number | null {
  if (v === null || v === undefined || v === '') return null;
  const n = typeof v === 'number' ? v : Number(asString(v));
  return Number.isFinite(n) ? n : null;
}

/**
 * SA's incident level as a label: 1 -> "Level 1".
 *
 * The CFS sends "L1", the MFS a number, and older CFS records a number
 * too, so all three are read. This is the size of the job (it is 1 for a
 * grass fire with no appliances and for a car crash alike), NOT a public
 * warning — see saWarning for that.
 */
export function saIncidentLevel(level: unknown): string {
  const m = /^L?\s*([1-3])$/i.exec(asString(level));
  return m ? `Level ${m[1]}` : '';
}

/** Rank of each AWS level, so the most serious attached warning wins. */
const AWS_LEVELS: readonly [RegExp, string][] = [
  [/emergency/i, 'Emergency Warning'],
  [/watch\s*(and|&)\s*act/i, 'Watch and Act'],
  [/advice/i, 'Advice'],
];

/**
 * The Australian Warning System level of the warnings attached to a CFS
 * incident, and what that warning tells people to do.
 *
 * The CFS names the level in `category` ("Watch and Act") and the call to
 * action in `warning_type` ("Prepare to Leave"). The action is never read
 * as a level: "Leave Now" goes out with more than one of them. A message
 * that is not marked `is_warning` is an incident update and sets nothing.
 * With several warnings the most serious wins, and the action is that
 * warning's own. A category that is not one of the three AWS names keeps
 * its own wording rather than being guessed into one.
 */
export function saWarning(messages: unknown): { level: string; action: string } {
  let out = { level: '', action: '' };
  if (!Array.isArray(messages)) return out;
  let best = -1;
  for (const m of messages) {
    if (!m || typeof m !== 'object') continue;
    const msg = m as Record<string, unknown>;
    if (msg['is_warning'] !== true) continue;
    const category = tidy(msg['category']);
    const action = tidy(msg['warning_type']);
    const rank = AWS_LEVELS.findIndex(([re]) => re.test(category));
    const score = rank === -1 ? 0 : AWS_LEVELS.length - rank;
    if (score <= best) continue;
    best = score;
    out = { level: rank === -1 ? category : AWS_LEVELS[rank]![1], action };
  }
  return out;
}

/** Words that stay as they are when a type is title-cased. */
const KEEP_UPPER = new Set(['LPG', 'BBQ', 'SAAS', 'SAPOL', 'MFS', 'CFS', 'SES', 'CFA', 'RFS', 'AFA', 'MVA']);
const KEEP_LOWER = new Set(['and', 'or', 'of', 'to', 'in', 'on']);

/**
 * "GRASS FIRE" and "Grass fire" -> "Grass Fire".
 *
 * The new CFS feed sends types in capitals, and now and then in sentence
 * case, where the old one (and the MFS) wrote them the way the CFS's own
 * type list does. Left alone, one kind of job showed up as two filter
 * pills. Only all-caps and sentence-case strings are touched, so a type
 * already written in mixed case ("Fire Alarm (AFA)") keeps its own
 * acronyms. Known acronyms stay upper; "and"/"or" stay lower, as in the
 * CFS list.
 */
export function saTypeCase(type: string): string {
  const allCaps = type === type.toUpperCase();
  const sentence = type.slice(1) === type.slice(1).toLowerCase();
  if (!allCaps && !sentence) return type;
  return type
    .split(/(\s+|\/)/)
    .map((w, i) => {
      if (!w || /^(\s+|\/)$/.test(w)) return w;
      const bare = w.replace(/[^A-Za-z]/g, '').toUpperCase();
      if (KEEP_UPPER.has(bare)) return w.toUpperCase();
      const low = w.toLowerCase();
      if (i > 0 && KEEP_LOWER.has(low)) return low;
      return low.replace(/[a-z]/, (c) => c.toUpperCase());
    })
    .join('');
}

/**
 * Where an SA record belongs.
 * *
 * A FIRE SERVICE'S OWN JOBS STAY ON ITS OWN LAYER. Crashes, rescues,
 * alarms and assists are what these brigades spend most of their time
 * on, and pushing them to Hazards split one agency's work across two
 * layers — while NSW, whose feed has never been routed at all, kept its
 * MVA/Transport and Medical jobs on Fires the whole time. Only two
 * things are carved out: flooding, which belongs on Floods, and hazmat,
 * which is a different kind of emergency rather than a different kind
 * of fire.
 */
export function saLayerFor(text: string): SaLayer {
  const t = text.toLowerCase();
  if (/flood|water over|storm surge|tsunami/.test(t)) return 'flood';
  if (/hazmat|hazardous material|chemical|cbrne|radiolog|toxic/.test(t)) {
    return 'hazard';
  }
  return 'fire';
}

/**
 * The wall-clock time these feeds publish, as a real instant.
 *
 * `Date` is DD/MM/YYYY and `Time` is HH:mm, with no offset — and South
 * Australia runs on the half hour, ACST +09:30 in winter and ACDT
 * +10:30 in summer. So the offset has to be resolved for that instant
 * rather than assumed.
 *
 * `new Date("01/09/2026")` is NOT an option: that string is the first
 * of September here and the ninth of January to a JavaScript engine.
 *
 * The offset is looked up twice. The first pass asks what Adelaide's
 * offset was at roughly the right moment; the second re-asks at the
 * corrected instant, which matters only for a time within a couple of
 * hours of a daylight-saving change but is cheap insurance.
 */
export function adelaideIso(dateStr: unknown, timeStr: unknown): string {
  const m = /^(\d{1,2})\/(\d{1,2})\/(\d{4})$/.exec(asString(dateStr));
  if (!m) return '';
  const dd = m[1]!.padStart(2, '0');
  const mm = m[2]!.padStart(2, '0');
  const yyyy = m[3]!;
  const t = /^(\d{1,2}):(\d{2})/.exec(asString(timeStr));
  const hh = (t ? t[1]! : '0').padStart(2, '0');
  const mi = t ? t[2]! : '00';

  const wall = Date.UTC(Number(yyyy), Number(mm) - 1, Number(dd), Number(hh), Number(mi));
  if (!Number.isFinite(wall)) return '';

  let offset = adelaideOffsetMinutes(wall);
  offset = adelaideOffsetMinutes(wall - offset * 60_000);

  const sign = offset >= 0 ? '+' : '-';
  const abs = Math.abs(offset);
  const oh = String(Math.floor(abs / 60)).padStart(2, '0');
  const om = String(abs % 60).padStart(2, '0');
  return `${yyyy}-${mm}-${dd}T${hh}:${mi}:00${sign}${oh}:${om}`;
}

/** Adelaide's UTC offset, in minutes, at a given instant. */
function adelaideOffsetMinutes(utcMs: number): number {
  const dtf = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Australia/Adelaide',
    hour12: false,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
  const parts: Record<string, string> = {};
  for (const p of dtf.formatToParts(new Date(utcMs))) parts[p.type] = p.value;
  const asUtc = Date.UTC(
    Number(parts['year']),
    Number(parts['month']) - 1,
    Number(parts['day']),
    Number(parts['hour']) % 24,
    Number(parts['minute']),
    Number(parts['second']),
  );
  return (asUtc - utcMs) / 60_000;
}

/** `"-34.735,138.798"` -> `[lon, lat]`, or null when it isn't one. */
function pointFrom(location: unknown): [number, number] | null {
  const parts = asString(location).split(',');
  if (parts.length < 2) return null;
  const lat = Number(parts[0]);
  const lon = Number(parts[1]);
  return Number.isFinite(lat) && Number.isFinite(lon) ? [lon, lat] : null;
}

/**
 * Where it is, without saying the same thing twice.
 *
 * `Location_name` already reads "HUMBUG SCRUB, KELLY HILL RD"; the fire
 * ban district adds the region around it. Compared on containment, not
 * equality, because the two overlap on metro records where the district
 * is "ADELAIDE METROPOLITAN" and the location names an Adelaide street.
 */
function locationFor(name: string, district: string): string {
  const parts: string[] = [];
  for (const part of [name, district]) {
    if (!part) continue;
    const u = part.toUpperCase();
    if (parts.some((p) => p.toUpperCase().includes(u) || u.includes(p.toUpperCase()))) {
      continue;
    }
    parts.push(part);
  }
  return parts.join(', ');
}

/** How much is turned out to it; '' when the feed says nothing. */
function resourcesFor(resources: number | null, aircraft: number | null): string {
  const bits: string[] = [];
  if (resources && resources > 0) {
    bits.push(`${resources} ${resources === 1 ? 'appliance' : 'appliances'}`);
  }
  // "aircraft" is its own plural, unlike appliance/appliances above.
  if (aircraft && aircraft > 0) {
    bits.push(`${aircraft} aircraft`);
  }
  return bits.join(', ');
}

const AGENCY_URL: Record<SaAgency, string> = {
  SACFS: 'https://www.cfs.sa.gov.au/warnings-restrictions/warnings/incidents-warnings/',
  SAMFS: 'https://www.mfs.sa.gov.au/',
};

/** COMPLETE (MFS) and COMPLETED (CFS's own page checks for this) mean finished. */
function isClosed(status: string): boolean {
  return /^complete/i.test(status);
}

function obj(v: unknown): Record<string, unknown> {
  return v && typeof v === 'object' && !Array.isArray(v) ? (v as Record<string, unknown>) : {};
}

/**
 * The newest update attached to a CFS incident, for the popup.
 *
 * Message ids are timestamps ("20261219115243"), so the largest is the
 * latest. Only messages with a link count, the same filter the CFS's own
 * incidents page uses.
 */
function latestMessage(messages: unknown): { text: string; url: string } {
  if (!Array.isArray(messages)) return { text: '', url: '' };
  let best: Record<string, unknown> | null = null;
  for (const m of messages) {
    const msg = obj(m);
    if (!tidy(msg['url'])) continue;
    if (!best || asString(msg['id']) > asString(best['id'])) best = msg;
  }
  if (!best) return { text: '', url: '' };
  const label = tidy(best['category']) || (best['is_warning'] === true ? tidy(best['warning_type']) : '') || 'Incident Update';
  const what = tidy(best['title']) || tidy(best['area']);
  return { text: what ? `${label}: ${what}` : label, url: tidy(best['url']) };
}

/**
 * One record from the nested CFS feed (December 2026 onward), or null.
 *
 *   { id, reported: { date, time, tz }, agency,
 *     location: { name, coordinates: { lat, lon }, region, fbd },
 *     incident: { type, status, level }, resources: { ground, aircraft },
 *     messages: [{ id, category, is_warning, warning_type, title, area, url }] }
 */
function toCfsFeature(p: Record<string, unknown>): SaFeature | null {
  const id = asString(p['id']);
  if (!id) return null;

  const loc = obj(p['location']);
  const c = obj(loc['coordinates']);
  const lat = asString(c['lat']);
  const lon = asString(c['lon']);
  if (!lat || !lon) return null;
  const coords = pointFrom(`${lat},${lon}`);
  if (!coords) return null;

  const inc = obj(p['incident']);
  const rep = obj(p['reported']);
  const res = obj(p['resources']);

  const kind = saTypeCase(tidy(inc['type']));
  const name = tidy(loc['name']);
  const district = tidy(loc['fbd']);
  const status = tidy(inc['status']);
  const iso = adelaideIso(rep['date'], rep['time']);
  const resources = asInt(res['ground']);
  const aircraft = asInt(res['aircraft']);
  const msg = latestMessage(p['messages']);
  const warning = saWarning(p['messages']);

  return {
    type: 'Feature',
    geometry: { type: 'Point', coordinates: coords },
    properties: {
      title: [kind, name].filter(Boolean).join(' - ') || 'SACFS incident',
      guid: `sa:cfs:${id}`,
      status,
      location: locationFor(name, district),
      alertLevel: warning.level,
      action: warning.action,
      incidentLevel: saIncidentLevel(inc['level']),
      fireType: kind,
      responsibleAgency: 'SACFS',
      updated: iso
        ? new Date(iso).toLocaleString('en-AU', { timeZone: 'Australia/Adelaide' })
        : '',
      updatedISO: iso,
      layer: saLayerFor(`${kind} ${name}`),
      district,
      resources,
      aircraft,
      resourcesText: resourcesFor(resources, aircraft),
      text: msg.text,
      url: msg.url || AGENCY_URL.SACFS,
      is_active: !isClosed(status),
      agency: 'SACFS',
      source: 'sa_cfs',
    },
  };
}

/** One SA record, or null when it can't be placed. */
export function toSaFeature(raw: unknown, agency: SaAgency): SaFeature | null {
  if (!raw || typeof raw !== 'object') return null;
  const p = raw as Record<string, unknown>;

  // The nested CFS shape: an `incident` object and no IncidentNo.
  if (agency === 'SACFS' && p['IncidentNo'] === undefined && p['incident'] && typeof p['incident'] === 'object') {
    return toCfsFeature(p);
  }

  const id = asString(p['IncidentNo']);
  if (!id) return null;

  const coords = pointFrom(p['Location']);
  if (!coords) return null;

  const kind = saTypeCase(tidy(p['Type']));
  const name = tidy(p['Location_name']);
  const district = tidy(p['FBD']);
  const status = tidy(p['Status']);
  const iso = adelaideIso(p['Date'], p['Time']);
  const resources = asInt(p['Resources']);
  const aircraft = asInt(p['Aircraft']);
  const isCfs = agency === 'SACFS';

  return {
    type: 'Feature',
    geometry: { type: 'Point', coordinates: coords },
    properties: {
      // Neither feed has a headline, so build one the way the CFS's own
      // incident table reads a row: what it is, and where.
      title: [kind, name].filter(Boolean).join(' - ') || `${agency} incident`,
      // Namespaced per agency: the two share one dispatch sequence.
      guid: `sa:${isCfs ? 'cfs' : 'mfs'}:${id}`,
      status,
      location: locationFor(name, district),
      // The flat feeds carry no warnings, only the incident level.
      alertLevel: '',
      action: '',
      incidentLevel: saIncidentLevel(p['Level']),
      fireType: kind,
      responsibleAgency: agency,
      updated: iso
        ? new Date(iso).toLocaleString('en-AU', { timeZone: 'Australia/Adelaide' })
        : '',
      updatedISO: iso,
      layer: saLayerFor(`${kind} ${name}`),
      district,
      resources,
      aircraft,
      resourcesText: resourcesFor(resources, aircraft),
      text: tidy(p['Message']),
      url: tidy(p['Message_link']) || AGENCY_URL[agency],
      // COMPLETE is the feed's own word for finished. Everything else —
      // GOING, CONTROLLED — is still running.
      is_active: !isClosed(status),
      agency,
      source: isCfs ? 'sa_cfs' : 'sa_mfs',
    },
  };
}

/**
 * The resources line for a feature.
 *
 * It is now carried on the feature itself, so this reads the property
 * rather than reformatting the counts — the whole point of B3 was that
 * the rule should exist once.
 */
export function saResourcesText(f: SaFeature): string {
  return f.properties.resourcesText;
}

async function fetchFeed(url: string, agency: SaAgency, label: string): Promise<SaSnapshot> {
  let data: unknown;
  try {
    data = await fetchJson<unknown>(url, {
      headers: { 'User-Agent': 'Mozilla/5.0' },
      timeoutMs: 20_000,
    });
  } catch (err) {
    // SA ESS answers 200 with an HTML "File currently unavailable" page when
    // it has no file to give. Said plainly, so the admin panel does not show
    // a JSON parser complaining about a "<".
    if (/JSON parse failed/.test((err as Error).message ?? '')) {
      throw new Error(`${label}: SA ESS served its "file currently unavailable" page instead of the feed`);
    }
    throw err;
  }
  // These feeds are bare arrays. Anything else means SA ESS handed us
  // its "File Unavailable" page — which it serves with a 200, so the
  // status code proves nothing — or reshaped the feed. Throwing is what
  // makes the poller back off instead of publishing an empty state as
  // though South Australia had gone quiet.
  if (!Array.isArray(data)) {
    throw new Error(`${label}: feed did not return an array`);
  }
  const features: SaFeature[] = [];
  const seen = new Set<string>();
  // The CFS's own incidents page keeps only rows whose `agency` is CFS,
  // so the new feed may one day carry other services; do the same. The
  // flat feeds have no such field and pass.
  const want = agency === 'SACFS' ? 'CFS' : 'MFS';
  for (const item of data) {
    const tag = item && typeof item === 'object' ? asString((item as Record<string, unknown>)['agency']) : '';
    if (tag && tag.toUpperCase() !== want) continue;
    const f = toSaFeature(item, agency);
    if (!f) continue;
    if (seen.has(f.properties.guid)) continue;
    seen.add(f.properties.guid);
    features.push(f);
  }
  return { type: 'FeatureCollection', features, count: features.length };
}

export function fetchSaCfs(): Promise<SaSnapshot> {
  return fetchFeed(CFS_URL, 'SACFS', 'sa_cfs');
}

export function fetchSaMfs(): Promise<SaSnapshot> {
  return fetchFeed(MFS_URL, 'SAMFS', 'sa_mfs');
}

export default function register(): void {
  // archive_rfs, beside every other fire agency.
  registerSource<SaSnapshot>({
    name: 'sa_cfs',
    family: 'rfs',
    intervalMs: 120_000,
    fetch: fetchSaCfs,
  });
  registerSource<SaSnapshot>({
    name: 'sa_mfs',
    family: 'rfs',
    intervalMs: 120_000,
    fetch: fetchSaMfs,
  });
}

/** Every record, COMPLETE ones included — the archive wants those. */
export function saCfsSnapshot(): SaSnapshot {
  return liveStore.getData<SaSnapshot>('sa_cfs') ?? EMPTY;
}

export function saMfsSnapshot(): SaSnapshot {
  return liveStore.getData<SaSnapshot>('sa_mfs') ?? EMPTY;
}

/**
 * What the map should draw: incidents still running.
 *
 * SA leaves finished jobs in the feed for a while after they close — a
 * sampled sa_mfs poll had 2 of 7 records already COMPLETE — so serving
 * the raw snapshot put roughly a quarter of SA's pins on the map as live
 * work that had already been packed up. is_active is computed in
 * toSaFeature; this is the same filter NT applies, for the same reason,
 * and it belongs here rather than in the browser because no other layer
 * asks the frontend to do it.
 */
function activeOnly(snap: SaSnapshot): SaSnapshot {
  const features = snap.features.filter((f) => f.properties.is_active !== false);
  return { type: 'FeatureCollection', features, count: features.length };
}

export function saCfsActiveSnapshot(): SaSnapshot {
  return activeOnly(saCfsSnapshot());
}

export function saMfsActiveSnapshot(): SaSnapshot {
  return activeOnly(saMfsSnapshot());
}
