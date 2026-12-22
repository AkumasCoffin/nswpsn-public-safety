/**
 * South Australia (CFS + MFS) feed tests.
 *
 * Five things here would be wrong silently rather than loudly:
 *
 *   - a car crash landing on the bushfire layer, because SA writes
 *     "Vehicle Accident" and no other state's crash pattern matches it;
 *   - a timestamp read as an American date, because the feed publishes
 *     DD/MM/YYYY with no offset, from a state on the half hour;
 *   - SA ESS's "File Unavailable" HTML being parsed as a feed, because
 *     it is served with a 200;
 *   - the two agencies' guids colliding, because they share one
 *     dispatch sequence;
 *   - a COMPLETE job drawn as a live pin, because SA leaves finished
 *     incidents in the feed and is_active was computed but never used.
 *
 * All five are pinned below.
 */
import { describe, it, expect, beforeEach, vi } from 'vitest';

const { fetchJson } = vi.hoisted(() => ({ fetchJson: vi.fn() }));
vi.mock('../../../src/sources/shared/http.js', () => ({
  fetchJson,
  HttpError: class HttpError extends Error {},
}));

import { Hono } from 'hono';
import { liveStore } from '../../../src/store/live.js';
import {
  adelaideIso,
  fetchSaCfs,
  fetchSaMfs,
  saCfsActiveSnapshot,
  saCfsSnapshot,
  saIncidentLevel,
  saLayerFor,
  saMfsActiveSnapshot,
  saResourcesText,
  saTypeCase,
  saWarning,
  toSaFeature,
} from '../../../src/sources/saFire.js';
import { saFireRouter } from '../../../src/api/sa-fire.js';

/**
 * A CFS record from the feed that moved to /feeds/prod/ in December 2026,
 * verbatim in shape (F2612180100, 20 Dec 2026).
 */
const CFS_NEW = {
  id: 'F2612180100',
  reported: { date: '18/12/2026', time: '15:15', tz: 'Australia/Adelaide' },
  agency: 'CFS',
  location: {
    name: 'ALAWOONA',
    coordinates: { lat: '-34.742709', lon: '140.452172' },
    region: 'R3',
    fbd: 'MURRAYLANDS',
  },
  incident: { type: 'GRASS FIRE', status: 'Controlled', level: 'L1' },
  resources: { ground: 2, aircraft: 1 },
  messages: [
    {
      id: '20261219171124',
      category: '',
      is_warning: false,
      warning_type: '',
      title: 'KAROONDA, ALAWOONA',
      area: 'ALAWOONA',
      url: 'https://data.eso.sa.gov.au/notifications/prod/CFS-Bushfire-Alawoona-20261219171124.html',
    },
  ],
  messages_count: 1,
};

/** A CFS record in the old flat shape, still read in case it comes back. */
const CFS_BURN = {
  IncidentNo: '1722523',
  Date: '01/09/2026',
  Time: '14:47',
  Message: '',
  Message_link: '',
  Location_name: 'POINT TURTON, SAVIO ROAD',
  Region: '2',
  Type: 'Burn Off',
  Status: 'CONTROLLED',
  Level: 1,
  FBD: 'YORKE PENINSULA',
  Resources: 0,
  Aircraft: 0,
  Location: '-34.9516113050384,137.362538723942',
};

const CFS_CRASH = {
  ...CFS_BURN,
  IncidentNo: '1722524',
  Type: 'Vehicle Accident',
  Status: 'GOING',
  Location_name: 'HUMBUG SCRUB, KELLY HILL RD/KERSBROOK RD',
  FBD: 'MOUNT LOFTY RANGES',
  Resources: 3,
  Aircraft: 1,
  Location: '-34.7351868159934,138.798431627002',
};

const CFS_DONE = { ...CFS_BURN, IncidentNo: '1722527', Status: 'COMPLETE' };

/** MFS: the same shape minus Resources/Aircraft/Message, plus DIN. */
const MFS_ALARM = {
  IncidentNo: '1722545',
  Date: '01/09/2026',
  Time: '16:58',
  Location_name: 'GILLES STREET, ADELAIDE',
  Region: 'MFS',
  Type: 'Fire Alarm',
  Status: 'GOING',
  Level: 1,
  FBD: 'ADELAIDE METROPOLITAN',
  Location: '-34.9335194634621,138.611121652341',
  DIN: '119',
};

/** What SA ESS serves for a missing file — with a 200. */
const UNAVAILABLE_HTML =
  '<html><head><title>SA ESS - File Unavailable</title></head>'
  + '<body><p><h3>File currently unavailable, please try again</h3></p></body></html>';

describe('saLayerFor — routing is by event, not by agency', () => {
  it('keeps a vehicle accident on Fires, with the rest of CFS work', () => {
    // A fire service's own jobs stay on its own layer. Only flooding and
    // hazmat are carved out.
    expect(saLayerFor('Vehicle Accident')).toBe('fire');
  });

  it.each([
    ['Burn Off', 'fire'],
    ['Fire Alarm', 'fire'],
    ['Vehicle Fire', 'fire'],
    ['Bushfire', 'fire'],
    ['Grass Fire', 'fire'],
    ['Flood', 'flood'],
    ['Hazmat', 'hazard'],
    ['Rescue', 'fire'],
    ['Assist Agency', 'fire'],
    ['Other', 'fire'],
  ])('routes %s to %s', (type, layer) => {
    expect(saLayerFor(type)).toBe(layer);
  });

  it('still sends flooding to Floods, the one carve-out asked for', () => {
    expect(saLayerFor('Flood Rescue')).toBe('flood');
    expect(saLayerFor('Storm Surge')).toBe('flood');
  });
});

describe('saIncidentLevel', () => {
  it.each([
    [1, 'Level 1'],
    ['1', 'Level 1'],
    ['L1', 'Level 1'],
    ['l2', 'Level 2'],
    ['L3', 'Level 3'],
  ])('reads %s as %s', (level, label) => {
    // MFS sends a number, the new CFS feed "L1".
    expect(saIncidentLevel(level)).toBe(label);
  });

  it('treats anything outside the scale as no level', () => {
    for (const v of [0, 4, 'L4', null, undefined, '', 'x', {}]) {
      expect(saIncidentLevel(v)).toBe('');
    }
  });
});

describe('saWarning — only a published warning sets the AWS level', () => {
  const warn = (category: string, warning_type = '') => ({ is_warning: true, category, warning_type });

  it('is empty for incident updates, which are not warnings', () => {
    const none = { level: '', action: '' };
    expect(saWarning([{ is_warning: false, category: '', warning_type: '', url: 'u' }])).toEqual(none);
    expect(saWarning([])).toEqual(none);
    expect(saWarning(undefined)).toEqual(none);
  });

  // Pairs as the CFS published them for the Pata and Rockleigh fires, 22 Dec 2026.
  it.each([
    ['Watch and Act', 'Prepare to Leave'],
    ['Advice', 'Stay Informed'],
    ['Emergency Warning', 'Take Shelter Now'],
  ])('reads %s from category and keeps "%s" as the action', (level, action) => {
    expect(saWarning([warn(level, action)])).toEqual({ level, action });
  });

  it('takes the most serious when there are several, with its own action', () => {
    expect(saWarning([
      warn('Advice', 'Stay Informed'),
      warn('EMERGENCY WARNING', 'Leave Now'),
      warn('Watch and Act', 'Prepare to Leave'),
    ])).toEqual({ level: 'Emergency Warning', action: 'Leave Now' });
  });

  it('never guesses a level from the action or from an unfamiliar category', () => {
    expect(saWarning([warn('', 'Leave Now')])).toEqual({ level: '', action: 'Leave Now' });
    expect(saWarning([warn('Bushfire Message')])).toEqual({ level: 'Bushfire Message', action: '' });
    expect(saWarning([warn('Bushfire Message'), warn('Advice', 'Stay Informed')]).level).toBe('Advice');
  });
});

describe('saTypeCase', () => {
  it.each([
    ['GRASS FIRE', 'Grass Fire'],
    ['Grass fire', 'Grass Fire'],
    ['GRASS AND STUBBLE FIRE', 'Grass and Stubble Fire'],
    ['FLOODING/SALVAGE', 'Flooding/Salvage'],
    ['LPG CYLINDER', 'LPG Cylinder'],
    ['ASSIST SAPOL', 'Assist SAPOL'],
    ['HAZMAT', 'Hazmat'],
    ['Vehicle Accident', 'Vehicle Accident'],
    // Mixed case is the agency's own writing and is left alone.
    ['Fire Alarm (AFA)', 'Fire Alarm (AFA)'],
    ['FIRE ALARM (AFA)', 'Fire Alarm (AFA)'],
    ['', ''],
  ])('%s -> %s', (raw, want) => {
    expect(saTypeCase(raw)).toBe(want);
  });
});

describe('adelaideIso', () => {
  it('reads the date as DD/MM/YYYY, not as an American one', () => {
    // "01/09/2026" is the first of September here and the ninth of
    // January to a JavaScript engine, which is why the raw string is
    // never handed to new Date().
    expect(adelaideIso('01/09/2026', '15:37')).toBe('2026-09-01T15:37:00+09:30');
  });

  it('uses ACST in winter and ACDT in summer', () => {
    expect(adelaideIso('14/08/2026', '09:24')).toBe('2026-08-14T09:24:00+09:30');
    expect(adelaideIso('15/01/2026', '03:05')).toBe('2026-01-15T03:05:00+10:30');
  });

  it('produces a string that parses to the right instant', () => {
    expect(new Date(adelaideIso('01/09/2026', '15:37')).toISOString())
      .toBe('2026-09-01T06:07:00.000Z');
  });

  it('returns nothing rather than a guess when the date is unusable', () => {
    expect(adelaideIso('', '15:37')).toBe('');
    expect(adelaideIso('2026-09-01', '15:37')).toBe('');
    expect(adelaideIso('not a date', '')).toBe('');
  });
});

describe('toSaFeature', () => {
  it('maps a CFS record', () => {
    const f = toSaFeature(CFS_BURN, 'SACFS')!;
    // "lat,lon" as a string becomes [lon, lat] as GeoJSON wants.
    expect(f.geometry.coordinates).toEqual([137.362538723942, -34.9516113050384]);
    expect(f.properties).toMatchObject({
      guid: 'sa:cfs:1722523',
      title: 'Burn Off - POINT TURTON, SAVIO ROAD',
      status: 'CONTROLLED',
      fireType: 'Burn Off',
      // The flat feeds carry no warnings; level 1 is the job's size.
      alertLevel: '',
      incidentLevel: 'Level 1',
      layer: 'fire',
      district: 'YORKE PENINSULA',
      agency: 'SACFS',
      source: 'sa_cfs',
      is_active: true,
    });
    expect(f.properties.location).toBe('POINT TURTON, SAVIO ROAD, YORKE PENINSULA');
  });

  it('maps a record from the new nested CFS feed', () => {
    const f = toSaFeature(CFS_NEW, 'SACFS')!;
    expect(f.geometry.coordinates).toEqual([140.452172, -34.742709]);
    expect(f.properties).toMatchObject({
      guid: 'sa:cfs:F2612180100',
      title: 'Grass Fire - ALAWOONA',
      status: 'Controlled',
      fireType: 'Grass Fire',
      alertLevel: '',
      incidentLevel: 'Level 1',
      layer: 'fire',
      district: 'MURRAYLANDS',
      resources: 2,
      aircraft: 1,
      resourcesText: '2 appliances, 1 aircraft',
      text: 'Incident Update: KAROONDA, ALAWOONA',
      url: 'https://data.eso.sa.gov.au/notifications/prod/CFS-Bushfire-Alawoona-20261219171124.html',
      updatedISO: '2026-12-18T15:15:00+10:30',
      agency: 'SACFS',
      source: 'sa_cfs',
      is_active: true,
    });
    expect(f.properties.location).toBe('ALAWOONA, MURRAYLANDS');
  });

  it('uses the newest linked message, and the agency page when there is none', () => {
    const f = toSaFeature({
      ...CFS_NEW,
      messages: [
        { id: '20261219100000', category: 'Advice', is_warning: true, warning_type: 'Stay Informed', title: 'OLD', url: 'https://x/old' },
        { id: '20261219180000', category: '', is_warning: false, title: 'NEW', url: 'https://x/new' },
        { id: '20261219190000', category: '', is_warning: false, title: 'NO LINK', url: '' },
      ],
    }, 'SACFS')!;
    expect(f.properties.text).toBe('Incident Update: NEW');
    expect(f.properties.url).toBe('https://x/new');
    // The warning still sets the level even though a later update is newer.
    expect(f.properties.alertLevel).toBe('Advice');
    expect(f.properties.action).toBe('Stay Informed');

    const none = toSaFeature({ ...CFS_NEW, messages: [] }, 'SACFS')!;
    expect(none.properties.text).toBe('');
    expect(none.properties.url).toMatch(/cfs\.sa\.gov\.au/);
  });

  it('treats Going, Contained and Controlled as running, COMPLETED as finished', () => {
    for (const status of ['Going', 'Contained', 'Controlled']) {
      const f = toSaFeature({ ...CFS_NEW, incident: { ...CFS_NEW.incident, status } }, 'SACFS')!;
      expect(f.properties.is_active).toBe(true);
    }
    for (const status of ['Completed', 'COMPLETE']) {
      const f = toSaFeature({ ...CFS_NEW, incident: { ...CFS_NEW.incident, status } }, 'SACFS')!;
      expect(f.properties.is_active).toBe(false);
    }
  });

  it('drops a new-shape record with no id or no coordinates', () => {
    expect(toSaFeature({ ...CFS_NEW, id: '' }, 'SACFS')).toBeNull();
    expect(toSaFeature({ ...CFS_NEW, location: { name: 'X' } }, 'SACFS')).toBeNull();
    expect(toSaFeature({
      ...CFS_NEW, location: { ...CFS_NEW.location, coordinates: { lat: 'x', lon: '140' } },
    }, 'SACFS')).toBeNull();
  });

  it('namespaces the guid per agency, because they share a sequence', () => {
    // 1722523 is a CFS incident and 1722545 an MFS one, from one
    // dispatch counter. Nothing stops the numbers meeting.
    const a = toSaFeature({ ...CFS_BURN, IncidentNo: '999' }, 'SACFS')!;
    const b = toSaFeature({ ...MFS_ALARM, IncidentNo: '999' }, 'SAMFS')!;
    expect(a.properties.guid).toBe('sa:cfs:999');
    expect(b.properties.guid).toBe('sa:mfs:999');
    expect(a.properties.guid).not.toBe(b.properties.guid);
  });

  it('closes a record the feed calls COMPLETE and leaves the rest running', () => {
    expect(toSaFeature(CFS_DONE, 'SACFS')!.properties.is_active).toBe(false);
    expect(toSaFeature(CFS_BURN, 'SACFS')!.properties.is_active).toBe(true);
    expect(toSaFeature(CFS_CRASH, 'SACFS')!.properties.is_active).toBe(true);
  });

  it('counts what is turned out, and says nothing when there is nothing', () => {
    expect(saResourcesText(toSaFeature(CFS_CRASH, 'SACFS')!)).toBe('3 appliances, 1 aircraft');
    // Zero is the common case and means the feed has not said.
    expect(saResourcesText(toSaFeature(CFS_BURN, 'SACFS')!)).toBe('');
    // MFS carries neither field at all.
    expect(saResourcesText(toSaFeature(MFS_ALARM, 'SAMFS')!)).toBe('');
  });

  it('says one appliance rather than 1 appliances', () => {
    const f = toSaFeature({ ...CFS_CRASH, Resources: 1, Aircraft: 0 }, 'SACFS')!;
    expect(saResourcesText(f)).toBe('1 appliance');
  });

  it('carries the resources line on the feature, so the popup need not rebuild it', () => {
    // The contract with the frontend: a string, always present, empty
    // when nothing is turned out. map.html reads props.resourcesText
    // instead of re-deriving the singular/plural rule.
    expect(toSaFeature(CFS_CRASH, 'SACFS')!.properties.resourcesText)
      .toBe('3 appliances, 1 aircraft');
    expect(toSaFeature(CFS_BURN, 'SACFS')!.properties.resourcesText).toBe('');
    expect(toSaFeature(MFS_ALARM, 'SAMFS')!.properties.resourcesText).toBe('');
    // One aircraft is still "aircraft" — its own plural.
    expect(toSaFeature({ ...CFS_CRASH, Resources: 0 }, 'SACFS')!.properties.resourcesText)
      .toBe('1 aircraft');
  });

  it('does not repeat the district when the location already names it', () => {
    const f = toSaFeature(MFS_ALARM, 'SAMFS')!;
    expect(f.properties.location).toBe('GILLES STREET, ADELAIDE, ADELAIDE METROPOLITAN');
  });

  it('drops a record with no id and one that cannot be placed', () => {
    expect(toSaFeature({ ...CFS_BURN, IncidentNo: '' }, 'SACFS')).toBeNull();
    expect(toSaFeature({ ...CFS_BURN, Location: '' }, 'SACFS')).toBeNull();
    expect(toSaFeature({ ...CFS_BURN, Location: 'not,coords' }, 'SACFS')).toBeNull();
    expect(toSaFeature({ ...CFS_BURN, Location: '-34.9' }, 'SACFS')).toBeNull();
    expect(toSaFeature(null, 'SACFS')).toBeNull();
  });
});

describe('fetchSaCfs / fetchSaMfs', () => {
  beforeEach(() => {
    fetchJson.mockReset();
  });

  it('reads the new nested CFS feed', async () => {
    fetchJson.mockResolvedValue([CFS_NEW]);
    const snap = await fetchSaCfs();
    expect(snap.count).toBe(1);
    expect(snap.features[0]!.properties.guid).toBe('sa:cfs:F2612180100');
    // The new URL, not the criimson one that now serves "File Unavailable".
    expect(fetchJson.mock.calls[0]![0]).toBe('https://data.eso.sa.gov.au/feeds/prod/cfs_current_incidents.json');
  });

  it('keeps only CFS rows, as the CFS page does', async () => {
    fetchJson.mockResolvedValue([CFS_NEW, { ...CFS_NEW, id: 'M1', agency: 'MFS' }]);
    const snap = await fetchSaCfs();
    expect(snap.features.map((f) => f.properties.guid)).toEqual(['sa:cfs:F2612180100']);
  });

  it('reads the CFS array', async () => {
    fetchJson.mockResolvedValue([CFS_BURN, CFS_CRASH]);
    const snap = await fetchSaCfs();
    expect(snap.count).toBe(2);
    expect(snap.features.map((f) => f.properties.source)).toEqual(['sa_cfs', 'sa_cfs']);
  });

  it('reads the MFS array', async () => {
    fetchJson.mockResolvedValue([MFS_ALARM]);
    const snap = await fetchSaMfs();
    expect(snap.count).toBe(1);
    expect(snap.features[0]!.properties.agency).toBe('SAMFS');
  });

  it('throws on the "File Unavailable" page, which arrives with a 200', async () => {
    // The status code proves nothing on this host. If fetchJson ever
    // manages to parse the body, the array check is what stops an error
    // page being published as an empty state.
    fetchJson.mockResolvedValue(UNAVAILABLE_HTML);
    await expect(fetchSaCfs()).rejects.toThrow(/did not return an array/);
  });

  it('says so plainly when the page fails to parse as JSON', async () => {
    // What really happens: the page is HTML, so the JSON parse fails first.
    fetchJson.mockRejectedValue(new Error('JSON parse failed: Unexpected token <'));
    await expect(fetchSaCfs()).rejects.toThrow(/sa_cfs: SA ESS served its "file currently unavailable" page/);
  });

  it('passes any other failure through unchanged', async () => {
    fetchJson.mockRejectedValue(new Error('timeout after 20000ms'));
    await expect(fetchSaCfs()).rejects.toThrow(/timeout after 20000ms/);
  });

  it('throws when the payload is reshaped into an object', async () => {
    fetchJson.mockResolvedValue({ incidents: [CFS_BURN] });
    await expect(fetchSaMfs()).rejects.toThrow(/did not return an array/);
  });

  it('keeps one record per guid', async () => {
    fetchJson.mockResolvedValue([CFS_BURN, CFS_BURN]);
    expect((await fetchSaCfs()).count).toBe(1);
  });

  it('propagates an upstream failure so the poller backs off', async () => {
    fetchJson.mockRejectedValue(new Error('503'));
    await expect(fetchSaCfs()).rejects.toThrow('503');
  });

  it('drops unplaceable records without failing the batch', async () => {
    fetchJson.mockResolvedValue([CFS_BURN, { ...CFS_CRASH, Location: '' }]);
    expect((await fetchSaCfs()).count).toBe(1);
  });
});

/**
 * SA does not remove a job the moment it closes — it sits in the feed
 * marked COMPLETE. Measured on a live sa_mfs poll: 7 records, 2 of them
 * inactive. Serving the raw snapshot therefore drew finished work as
 * live pins, which is what these pin.
 */
describe('active-only snapshots', () => {
  function store(key: 'sa_cfs' | 'sa_mfs', raws: unknown[], agency: 'SACFS' | 'SAMFS'): void {
    const features = raws.map((r) => toSaFeature(r, agency)!);
    liveStore.set(key, { type: 'FeatureCollection', features, count: features.length });
  }

  beforeEach(() => {
    liveStore.delete('sa_cfs');
    liveStore.delete('sa_mfs');
  });

  it('drops a COMPLETE record and keeps a GOING one', () => {
    store('sa_cfs', [CFS_CRASH, CFS_DONE], 'SACFS');
    const active = saCfsActiveSnapshot();
    expect(active.count).toBe(1);
    expect(active.features.map((f) => f.properties.guid)).toEqual(['sa:cfs:1722524']);
    // The archive still wants both.
    expect(saCfsSnapshot().count).toBe(2);
  });

  it('filters MFS the same way', () => {
    store('sa_mfs', [MFS_ALARM, { ...MFS_ALARM, IncidentNo: '1722546', Status: 'COMPLETE' }], 'SAMFS');
    expect(saMfsActiveSnapshot().count).toBe(1);
  });

  it('is empty rather than undefined before the first poll', () => {
    expect(saCfsActiveSnapshot()).toEqual({ type: 'FeatureCollection', features: [], count: 0 });
    expect(saMfsActiveSnapshot().count).toBe(0);
  });
});

describe('GET /api/sa-fire/{cfs,mfs}', () => {
  const app = new Hono().route('/', saFireRouter);

  beforeEach(() => {
    const features = [CFS_CRASH, CFS_DONE].map((r) => toSaFeature(r, 'SACFS')!);
    liveStore.set('sa_cfs', { type: 'FeatureCollection', features, count: features.length });
    liveStore.delete('sa_mfs');
  });

  it('serves only what is still running', async () => {
    const res = await app.request('/api/sa-fire/cfs');
    expect(res.status).toBe(200);
    const body = (await res.json()) as { count: number; features: { properties: { status: string } }[] };
    expect(body.count).toBe(1);
    expect(body.features[0]!.properties.status).toBe('GOING');
  });

  it('serves everything under ?all=1, the debugging escape hatch', async () => {
    const res = await app.request('/api/sa-fire/cfs?all=1');
    const body = (await res.json()) as { count: number };
    expect(body.count).toBe(2);
  });

  it('does not 500 on an unpolled feed', async () => {
    const res = await app.request('/api/sa-fire/mfs');
    expect(res.status).toBe(200);
    expect((await res.json() as { count: number }).count).toBe(0);
  });
});
