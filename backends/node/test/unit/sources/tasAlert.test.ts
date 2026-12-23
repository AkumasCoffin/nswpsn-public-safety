/**
 * TasALERT, as captured from alert.tas.gov.au on 23 Dec 2026 (outlines and
 * text cut short).
 */
import { afterEach, describe, expect, it, vi } from 'vitest';

const fetchJson = vi.hoisted(() => vi.fn());
vi.mock('../../../src/sources/shared/http.js', () => ({ fetchJson }));

import {
  _resetTasFeed,
  fetchTasIncidents,
  fetchTasWarnings,
  parseTasFeed,
  parseTasFireBans,
  parseTasSaferPlaces,
  tasAction,
  tasAddress,
  tasAlertLevel,
  tasLayerFor,
  toTasIncident,
  toTasWarning,
} from '../../../src/sources/tasAlert.js';

const FLINDERS = 'dfb00fce-0000-4000-8000-000000000001';
const bushfire = { name: 'Bushfire', eventCode: 'bushFire', eventIcon: 'fire', changed: '2026-04-23T01:39:18+00:00' };

const square = (lon: number, lat: number, size: number): number[][] => [
  [lon, lat],
  [lon + size, lat],
  [lon + size, lat + size],
  [lon, lat + size],
  [lon, lat],
];

const incident = (over: Record<string, unknown> = {}, geometry: unknown = undefined) => ({
  type: 'Feature',
  geometry: geometry ?? { type: 'GeometryCollection', geometries: [{ type: 'Point', coordinates: [147.899, -39.78] }] },
  properties: {
    id: FLINDERS,
    title: 'Bushfire',
    created: '2026-11-19T00:35:00+00:00',
    changed: '2026-12-23T06:07:30+00:00',
    bodyHtml: '<p>The fire made an 8 km run south.</p><p>Crews &amp; aircraft are working.</p>',
    burntArea: '20281.100',
    burntAreaGeometry: null,
    callTime: '2026-11-19T11:30:55+11:00',
    location: { lat: -39.78, lng: 147.899, value: '-39.78, 147.899' },
    number: '047920-19112026',
    address: 'PALANA ROAD,PALANA,7255',
    status: 'Not Under Control',
    type: bushfire,
    feedType: 'incident',
    ...over,
  },
});

const warning = (over: Record<string, unknown> = {}) => ({
  type: 'Feature',
  // The polygon comes before the point on some records and after it on others.
  geometry: {
    type: 'GeometryCollection',
    geometries: [
      { type: 'Polygon', coordinates: [square(147.79, -39.9, 0.05)] },
      { type: 'Point', coordinates: [147.797677, -39.898365] },
    ],
  },
  properties: {
    id: 'w1',
    title: 'Bushfire Watch and Act - West End, Pine Scrub and Leeka - Monitor conditions as they are changing',
    changed: '2026-12-22T04:40:53+00:00',
    publishedAt: '2026-12-22T04:40:53+00:00',
    alertLevel: 'watch_and_act',
    area: 'West End, Pine Scrub and Leeka and surrounds ',
    bodyHtml: '<p>Leave early.</p>',
    type: bushfire,
    incident: { id: FLINDERS, title: '047920-19112026', status: 'Not Under Control' },
    nearbySaferPlace: null,
    evacuationCentre: {
      title: 'Flinders Arts and Entertainment Centre',
      address: { address_line1: '9b Patrick Street', locality: 'Whitemark' },
    },
    feedType: 'warning',
    ...over,
  },
});

afterEach(() => {
  _resetTasFeed();
  fetchJson.mockReset();
  vi.useRealTimers();
});

describe('TasALERT incidents', () => {
  it('reads one into the shared shape', () => {
    const f = toTasIncident(incident())!;
    expect(f.geometry.coordinates).toEqual([147.899, -39.78]);
    expect(f.properties).toMatchObject({
      guid: `tas:${FLINDERS}`,
      title: 'Bushfire - Palana',
      location: 'Palana Road, Palana',
      status: 'Not Under Control',
      alertLevel: '',
      fireType: 'Bushfire',
      size: '20,281.1 ha',
      layer: 'fire',
      text: 'The fire made an 8 km run south. Crews & aircraft are working.',
      eventRef: FLINDERS,
      incidentRef: '',
      updatedISO: '2026-12-23T06:07:30+00:00',
      polygons: [],
      link: `https://alert.tas.gov.au/?list=incidents&id=${FLINDERS}`,
      source: 'tas_incident',
    });
    // Hobart, daylight saving: 06:07 UTC is 5:07 pm.
    expect(f.properties.updated).toMatch(/5:07:30/);
  });

  it('says "Being Controlled" for the dispatch system\'s "Stop", as TasALERT\'s map does', () => {
    expect(toTasIncident(incident({ status: 'Stop' }))!.properties.status).toBe('Being Controlled');
    expect(toTasIncident(incident({ status: 'Patrol' }))!.properties.status).toBe('Patrol');
  });

  it('simplifies the burnt area to its outer rings and drops specks', () => {
    // A 0.05° square with a point every 0.0001°, a hole, and a speck beside it.
    const dense: number[][] = [];
    for (let i = 0; i < 500; i++) dense.push([147.9 + i * 0.0001, -39.8]);
    for (let i = 0; i < 500; i++) dense.push([147.95, -39.8 + i * 0.0001]);
    for (let i = 0; i < 500; i++) dense.push([147.95 - i * 0.0001, -39.75]);
    for (let i = 0; i <= 500; i++) dense.push([147.9, -39.75 - i * 0.0001]);
    const burnt = { type: 'MultiPolygon', coordinates: [[dense, square(147.91, -39.79, 0.01)], [square(148, -39.8, 0.0006)]] };
    const { polygons } = toTasIncident(incident({ burntAreaGeometry: burnt }))!.properties;
    expect(polygons).toHaveLength(1);
    expect(polygons[0]).toHaveLength(5);
  });

  it('keeps a small fire\'s burnt area when it is all there is', () => {
    const burnt = { type: 'Polygon', coordinates: [square(147.2, -43.1, 0.0006)] };
    expect(toTasIncident(incident({ burntAreaGeometry: burnt }))!.properties.polygons).toHaveLength(1);
  });

  it('pins from `location` when there is no point, and leaves out what it cannot place', () => {
    const bare = { type: 'GeometryCollection', geometries: [] };
    expect(toTasIncident(incident({}, bare))!.geometry.coordinates).toEqual([147.899, -39.78]);
    expect(toTasIncident(incident({ location: null }, bare))).toBeNull();
    expect(toTasIncident(incident({ id: null }))).toBeNull();
    expect(toTasIncident(null)).toBeNull();
  });

  it('reads an address: no postcode, a site named twice once', () => {
    expect(tasAddress('LAUNCESTON WASTE CENTRE,LAUNCESTON WASTE CENTRE,19 CAVALRY ROAD,MOWBRAY,7248')).toEqual({
      location: 'Launceston Waste Centre, 19 Cavalry Road, Mowbray',
      suburb: 'Mowbray',
    });
    expect(tasAddress(null)).toEqual({ location: '', suburb: '' });
  });
});

describe('TasALERT warnings', () => {
  it('reads one, with its level, area, action and incident', () => {
    const p = toTasWarning(warning())!.properties;
    expect(p).toMatchObject({
      guid: 'tasw:w1',
      alertLevel: 'Watch and Act',
      status: '',
      location: 'West End, Pine Scrub and Leeka and surrounds',
      action: 'Monitor conditions as they are changing',
      eventRef: FLINDERS,
      incidentRef: FLINDERS,
      evacuationCentre: 'Flinders Arts and Entertainment Centre, 9b Patrick Street, Whitemark',
      saferPlace: '',
      layer: 'fire',
      source: 'tas_warning',
    });
    expect(p.polygons).toEqual([square(147.79, -39.9, 0.05)]);
  });

  it('keeps every warning of one incident, each at its own level', () => {
    const { incidents, warnings } = parseTasFeed({
      features: [
        incident(),
        warning(),
        warning({ id: 'w2', alertLevel: 'advice' }),
        warning({ id: 'w3', alertLevel: 'emergency_warning' }),
        // The same record twice, and a kind nobody has seen.
        warning(),
        { type: 'Feature', geometry: null, properties: { feedType: 'notice' } },
      ],
    });
    expect(incidents.count).toBe(1);
    expect(warnings.features.map((f) => [f.properties.incidentRef, f.properties.alertLevel])).toEqual([
      [FLINDERS, 'Watch and Act'],
      [FLINDERS, 'Advice'],
      [FLINDERS, 'Emergency Warning'],
    ]);
  });

  it('a warning with no level or incident has neither', () => {
    const p = toTasWarning(
      warning({
        title: 'Emergency Assistance Grants - Flinders Island',
        alertLevel: null,
        incident: null,
        type: { name: 'Other Non-Urgent Alert', eventCode: 'other' },
      }),
    )!.properties;
    expect(p).toMatchObject({ alertLevel: '', incidentRef: '', action: '', layer: 'hazard' });
  });

  it('reads levels, actions and layers', () => {
    expect(tasAlertLevel('advice')).toBe('Advice');
    expect(tasAlertLevel('emergency_warning')).toBe('Emergency Warning');
    expect(tasAlertLevel('all_clear')).toBe('All clear');
    expect(tasAction('Bushfire Watch and Act - Five Mile Jim Road, Lughrata and surrounds  - Not safe to return')).toBe('Not safe to return');
    expect(tasLayerFor('smoke', 'Smoke Alert', true)).toBe('fire');
    expect(tasLayerFor('riverineflod', 'Riverine Flood', true)).toBe('flood');
    expect(tasLayerFor('hazmat', 'Hazardous Materials', false)).toBe('hazard');
    expect(tasLayerFor('storm', 'Severe Weather', true)).toBe('hazard');
    // A crash crews are at stays on Fires, as every fire service's does.
    expect(tasLayerFor('roadCrash', 'Motor Vehicle Accident', false)).toBe('fire');
  });
});

describe('the shared download', () => {
  it('is one request for both sources, and a new one the next poll', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    fetchJson.mockResolvedValue({ features: [incident(), warning()] });
    const [i, w] = await Promise.all([fetchTasIncidents(), fetchTasWarnings()]);
    expect([i.count, w.count]).toEqual([1, 1]);
    expect(fetchJson).toHaveBeenCalledTimes(1);
    vi.setSystemTime(Date.now() + 120_000);
    await fetchTasIncidents();
    expect(fetchJson).toHaveBeenCalledTimes(2);
  });

  it('does not share a failure, and a reshaped payload is one', async () => {
    fetchJson.mockResolvedValueOnce({ error: 'gone' });
    await expect(fetchTasIncidents()).rejects.toThrow(/no features array/);
    fetchJson.mockResolvedValueOnce({ features: [] });
    expect((await fetchTasWarnings()).count).toBe(0);
  });
});

describe('fire bans and safer places', () => {
  const area = (over: Record<string, unknown>, geometry: unknown = { type: 'Polygon', coordinates: [square(147, -42, 0.5)] }) => ({
    type: 'Feature',
    geometry,
    properties: { NAME: "Break O'Day", state: 'permits_required', start: '2026-10-28T15:00:00Z', end: null, ...over },
  });

  it('labels a permit area, a Total Fire Ban, and a kind it does not know', () => {
    const { features } = parseTasFireBans({
      features: [
        area({}),
        area({ NAME: 'Sorell', state: 'tfb', end: '2026-12-24T13:00:00Z' }),
        area({ NAME: 'Tasman', state: 'burn_restriction' }),
        area({ NAME: 'Nowhere' }, null),
      ],
    });
    expect(features.map((f) => [f.properties.title, f.properties.label, f.properties.end])).toEqual([
      ["Break O'Day", 'Fire permit required', ''],
      ['Sorell', 'Total Fire Ban', '2026-12-24T13:00:00Z'],
      ['Tasman', 'Burn restriction', ''],
    ]);
  });

  it('no bans is an answer; no array, or no safer places at all, is a fault', () => {
    expect(parseTasFireBans({ features: [] }).count).toBe(0);
    expect(() => parseTasFireBans({})).toThrow();
    expect(() => parseTasSaferPlaces({ features: [] })).toThrow();
    const place = {
      type: 'Feature',
      id: 17181,
      geometry: { type: 'Point', coordinates: [146.13, -41.53] },
      properties: { title: '836 Lorinna Road', address: null, source: 'arcgis' },
    };
    expect(parseTasSaferPlaces({ features: [place] }).features[0]!.properties).toEqual({
      id: 'tas:17181', title: '836 Lorinna Road', address: '', state: 'TAS', agency: 'TasALERT',
    });
  });
});
