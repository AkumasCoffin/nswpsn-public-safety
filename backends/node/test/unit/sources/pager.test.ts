/**
 * Unit tests for the pager source fetcher and message parsers.
 *
 * `fetchPager` short-circuits when PAGERMON_URL is unset (the default
 * in the test env). For the "happy path" test we override the config
 * lookup by mocking ../../../src/config.js.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const fetchJsonMock = vi.fn();
// Keep all the other config fields the rest of the import graph reads
// (LOG_LEVEL is used by lib/log.ts when pager.ts imports it). We only
// override PAGERMON_URL / PAGERMON_API_KEY per test.
const configMock: Record<string, unknown> = {
  LOG_LEVEL: 'warn',
  NODE_ENV: 'test',
  STATE_DIR: './test/.tmp-state',
  LIVE_PERSIST_INTERVAL_MS: 30_000,
  ARCHIVE_FLUSH_INTERVAL_MS: 30_000,
  NSWPSN_API_KEY: 'test-key',
  PORT: 3001,
};

vi.mock('../../../src/sources/shared/http.js', () => ({
  fetchText: vi.fn(),
  fetchJson: fetchJsonMock,
  fetchRaw: vi.fn(),
  HttpError: class extends Error {},
}));

vi.mock('../../../src/config.js', () => ({
  config: configMock,
  modeLabel: () => 'dev',
}));

describe('pager.parsePagerCoords', () => {
  it('extracts strict [lon,lat] format', async () => {
    const { parsePagerCoords } = await import('../../../src/sources/pager.js');
    expect(parsePagerCoords('foo [151.2,-33.8] bar')).toEqual([-33.8, 151.2]);
  });

  it('returns nulls when no coords present', async () => {
    const { parsePagerCoords } = await import('../../../src/sources/pager.js');
    expect(parsePagerCoords('no coords here')).toEqual([null, null]);
  });

  // FOR-13: the unbracketed fallback pattern used to accept any
  // comma-separated number pair in the body, so a unit/lot/street-number
  // pair got read as real coordinates. These are the documented body
  // formats from this file's own comments (:109-114).
  it('extracts bracketed coords from a full RFS detail line', async () => {
    const { parsePagerCoords } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerCoords(
        'CAP - 26-121910 - MVA - INCIDENT CALL - 10 SMITH ST - [151.2093,-33.8688]',
      ),
    ).toEqual([-33.8688, 151.2093]);
  });

  it('returns nulls for a coordless FRNSW FRINC turnout header', async () => {
    const { parsePagerCoords } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerCoords('FRINC TYPE: AFA TURNOUT: 405 INC: 146685-28072026'),
    ).toEqual([null, null]);
  });

  it('rejects a fabricated pair from a unit number', async () => {
    const { parsePagerCoords } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerCoords('CAP - 26-121910 - AFA - UNIT 5, 12 SMITH ST PARRAMATTA'),
    ).toEqual([null, null]);
  });

  it('rejects a fabricated pair from a lot number (invalid latitude)', async () => {
    const { parsePagerCoords } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerCoords('CAP - 0053-6653 - GRASS FIRE - LOT 3, 221 OLD NORTHERN RD'),
    ).toEqual([null, null]);
  });

  it('rejects a fabricated pair from a street-number pair', async () => {
    const { parsePagerCoords } = await import('../../../src/sources/pager.js');
    expect(parsePagerCoords('RESPOND TO 2, 4 BRIDGE ST - STOP MESSAGE')).toEqual([
      null,
      null,
    ]);
  });

  it('rejects an in-range-but-non-AU bracketed pair', async () => {
    const { parsePagerCoords } = await import('../../../src/sources/pager.js');
    // Valid lat/lon per se (London), but well outside the AU bbox every
    // real source for this feed falls within.
    expect(parsePagerCoords('foo [-0.1278,51.5074] bar')).toEqual([null, null]);
  });
});

describe('pager.parsePagerIncidentId', () => {
  it('extracts xx-xxxxxx format', async () => {
    const { parsePagerIncidentId } = await import('../../../src/sources/pager.js');
    expect(parsePagerIncidentId('Incident 25-139605 reported')).toBe('25-139605');
  });

  it('falls back to xxxx-xxxx', async () => {
    const { parsePagerIncidentId } = await import('../../../src/sources/pager.js');
    expect(parsePagerIncidentId('code 0053-6653 ack')).toBe('0053-6653');
  });

  it('returns null when no id', async () => {
    const { parsePagerIncidentId } = await import('../../../src/sources/pager.js');
    expect(parsePagerIncidentId('plain text')).toBeNull();
  });
});

describe('pager.parsePagerIncidentId (FRNSW)', () => {
  it('extracts an FRNSW FRINC turnout id', async () => {
    const { parsePagerIncidentId } = await import('../../../src/sources/pager.js');
    expect(parsePagerIncidentId('FRINC TYPE: AFA TURNOUT: 405 INC: 146685-28072026')).toBe(
      '146685-28072026',
    );
  });
});

describe('pager.stripLeadingPagerDate', () => {
  const DATED =
    '08 September 2026 14:31:37 CVDO - 26-126950 - Bush Fire - FIRECALL - ARMIDALE RD,BLAXLANDS CREEK RD,BLAXLANDS CREEK,CLARENCE VALLEY (NSW),2460 - [152.785315,-29.911881]';

  it('strips a full leading dispatch date (new CAD lines)', async () => {
    const { stripLeadingPagerDate } = await import('../../../src/sources/pager.js');
    expect(stripLeadingPagerDate(DATED)).toBe(
      'CVDO - 26-126950 - Bush Fire - FIRECALL - ARMIDALE RD,BLAXLANDS CREEK RD,BLAXLANDS CREEK,CLARENCE VALLEY (NSW),2460 - [152.785315,-29.911881]',
    );
  });

  it('strips a bare HH:MM:SS prefix and leaves undated bodies alone', async () => {
    const { stripLeadingPagerDate } = await import('../../../src/sources/pager.js');
    expect(stripLeadingPagerDate('14:31:37 CVDO - 26-126950 - Bush Fire')).toBe('CVDO - 26-126950 - Bush Fire');
    expect(stripLeadingPagerDate('CVDO - 26-126950 - Bush Fire')).toBe('CVDO - 26-126950 - Bush Fire');
    // A body that opens with a street number must not lose it.
    expect(stripLeadingPagerDate('6 LARKINS LANE,YALLAH')).toBe('6 LARKINS LANE,YALLAH');
  });

  it('date-prefixed lines still parse type/address/coords/id', async () => {
    const { parsePagerType, parsePagerAddress, parsePagerCoords, parsePagerIncidentId } =
      await import('../../../src/sources/pager.js');
    expect(parsePagerType(DATED)).toEqual({ type: 'Bush Fire', callClass: 'FIRECALL' });
    expect(parsePagerAddress(DATED)).toBe(
      'ARMIDALE RD,BLAXLANDS CREEK RD,BLAXLANDS CREEK,CLARENCE VALLEY (NSW),2460',
    );
    expect(parsePagerCoords(DATED)).toEqual([-29.911881, 152.785315]);
    expect(parsePagerIncidentId(DATED)).toBe('26-126950');
  });
});

describe('pager.parsePagerType', () => {
  it('parses type + call class from a standard RFS detail line', async () => {
    const { parsePagerType } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerType(
        'CVCOUCR7 - 26-122002 - Bush Fire - FIRECALL - 526 MIDDLE CREEK RD,KANGAROO CREEK,CLARENCE VALLEY (NSW),2460 - [152.91203,-29.926772]',
      ),
    ).toEqual({ type: 'Bush Fire', callClass: 'FIRECALL' });
  });

  it('parses type when the call class is absent', async () => {
    const { parsePagerType } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerType('ISDO - 26-121910 - MVA - 6 LARKINS LANE,YALLAH,WOLLONGONG CITY (NSW),2530 - [150.77867,-34.53929]'),
    ).toEqual({ type: 'MVA', callClass: '' });
  });

  it('skips a VRA service tag to find the real type', async () => {
    const { parsePagerType } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerType('VRCENTR414 - 26-121994 - VRA - ROAD CRASH RESCUE - AML SOUTHBOUND M1'),
    ).toEqual({ type: 'ROAD CRASH RESCUE', callClass: '' });
  });

  it('parses an FRNSW FRINC header type with a TURNOUT class', async () => {
    const { parsePagerType } = await import('../../../src/sources/pager.js');
    expect(parsePagerType('FRINC TYPE: HOUSE FIRE TURNOUT: 405 INC: 146685-28072026')).toEqual({
      type: 'HOUSE FIRE',
      callClass: 'TURNOUT',
    });
  });

  it('returns no type for a Stop Message (no bogus free-text type)', async () => {
    const { parsePagerType } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerType('26-121998 CVGRACI1 Stop Message // SWALLOW RD SOUTH GRAFTON - NO NEED TO ATTEND THANKS.'),
    ).toEqual({ type: '', callClass: '' });
    expect(
      parsePagerType('HKHORNS - 26-119173 - STOP -STAND DOWN - NNTA THANKS FOR YOUR TURNOUT.'),
    ).toEqual({ type: '', callClass: '' });
  });
});

describe('pager.parsePagerStop', () => {
  it('detects the Stop Message variants', async () => {
    const { parsePagerStop } = await import('../../../src/sources/pager.js');
    expect(parsePagerStop('26-121998 CVGRACI1 Stop Message // no need to attend')).toBe(true);
    expect(parsePagerStop('HKHORNS - 26-119173 - STOP -STAND DOWN - NNTA THANKS')).toBe(true);
    expect(parsePagerStop('STOP MESSAGE - STAND DOWN NNTA THANKS')).toBe(true);
    expect(parsePagerStop('CVCOUCR7 - 26-122002 - Bush Fire - FIRECALL - x')).toBe(false);
  });
});

describe('pager.inferPagerAgency', () => {
  it('infers FRNSW / NSWRFS / VRA / SES from the body', async () => {
    const { inferPagerAgency } = await import('../../../src/sources/pager.js');
    expect(inferPagerAgency('FRINC TYPE: AFA TURNOUT: 405 INC: 146685-28072026', '')).toBe('FRNSW');
    expect(inferPagerAgency('CVCOUCR7 - 26-122002 - Bush Fire - FIRECALL - x', '')).toBe('NSWRFS');
    expect(inferPagerAgency('VRCENTR414 - 26-121994 - VRA - ROAD CRASH RESCUE - x', '')).toBe('VRA');
    expect(inferPagerAgency('SEZWCB GLR at ASCOT ROAD, BOWRAL', '')).toBe('SES');
  });

  it('respects an explicit upstream tag over body guessing', async () => {
    const { inferPagerAgency } = await import('../../../src/sources/pager.js');
    expect(inferPagerAgency('26-122002 Bush Fire', 'Rural Fire Service')).toBe('NSWRFS');
    expect(inferPagerAgency('plain text', 'Ambulance')).toBe('NSWAS');
  });
});

describe('pager.parsePagerAddress', () => {
  it('returns the address after type/call class', async () => {
    const { parsePagerAddress } = await import('../../../src/sources/pager.js');
    expect(
      parsePagerAddress('CVCOUCR7 - 26-122002 - Bush Fire - FIRECALL - 526 MIDDLE CREEK RD,KANGAROO CREEK - [152.9,-29.9]'),
    ).toBe('526 MIDDLE CREEK RD,KANGAROO CREEK');
  });
});

describe('pager.fetchPager', () => {
  beforeEach(() => {
    fetchJsonMock.mockReset();
    delete configMock['PAGERMON_URL'];
    delete configMock['PAGERMON_API_KEY'];
  });

  it('returns empty when PAGERMON_URL is unset', async () => {
    const { fetchPager } = await import('../../../src/sources/pager.js');
    const out = await fetchPager();
    expect(out).toEqual({ messages: [], count: 0 });
    expect(fetchJsonMock).not.toHaveBeenCalled();
  });

  it('groups messages by incident id and inherits canonical coords', async () => {
    configMock['PAGERMON_URL'] = 'http://pager.example/api/messages';
    fetchJsonMock.mockResolvedValueOnce({
      messages: [
        {
          id: 1,
          address: 'C001',
          alias: 'STN1',
          agency: 'Fire',
          source: 'pocsag',
          timestamp: 1700000000,
          message: 'Incident 25-139605 [151.2,-33.8] respond',
        },
        {
          id: 2,
          address: 'C002',
          timestamp: 1700000010,
          // Same incident — no coords here, should inherit from msg 1.
          message: 'Incident 25-139605 ack',
        },
        {
          id: 3,
          address: 'C003',
          timestamp: 1700000020,
          // No id, no coords — dropped.
          message: 'just a status update',
        },
      ],
    });

    const { fetchPager } = await import('../../../src/sources/pager.js');
    const out = await fetchPager();
    expect(out.count).toBe(2);
    for (const m of out.messages) {
      expect(m.lat).toBe(-33.8);
      expect(m.lon).toBe(151.2);
      expect(m.incident_id).toBe('25-139605');
    }
    expect(fetchJsonMock).toHaveBeenCalledWith(
      'http://pager.example/api/messages?limit=100',
      expect.any(Object),
    );
  });

  it('takes an incident\'s pin from its EARLIEST page, so a later page cannot move it', async () => {
    configMock['PAGERMON_URL'] = 'http://pager.example/api/messages';
    fetchJsonMock.mockResolvedValueOnce({
      // Pagermon order: newest first. The newest page quotes the same incident
      // with different coords (a fake, or a correction we don't trust).
      messages: [
        { id: 9, address: '1418811', timestamp: 1700000500, message: 'Incident 25-139605 [149.1,-35.3] respond' },
        { id: 4, address: '1418811', timestamp: 1700000000, message: 'Incident 25-139605 [151.2,-33.8] respond' },
      ],
    });
    const { fetchPager } = await import('../../../src/sources/pager.js');
    const out = await fetchPager();
    expect(out.count).toBe(2);
    for (const m of out.messages) {
      expect(m.lat).toBe(-33.8);
      expect(m.lon).toBe(151.2);
    }
  });

  it('includes apikey query param when configured', async () => {
    configMock['PAGERMON_URL'] = 'http://pager.example/api/messages';
    configMock['PAGERMON_API_KEY'] = 'sek=ret';
    fetchJsonMock.mockResolvedValueOnce({ messages: [] });
    const { fetchPager } = await import('../../../src/sources/pager.js');
    await fetchPager();
    expect(fetchJsonMock).toHaveBeenCalledWith(
      'http://pager.example/api/messages?apikey=sek%3Dret&limit=100',
      expect.any(Object),
    );
  });
});

// Shapes taken from the live Pagermon feed (Sep-Dec 2026 sample).
describe('pager parser: layouts from the live feed', () => {
  it('reads CAD call classes that do not end in CALL, so they stay out of the address', async () => {
    const { parsePagerType, parsePagerAddress } = await import('../../../src/sources/pager.js');
    const cases: Array<[string, string, string, string]> = [
      [
        'COCORIN - 26-130321 - Structure/building/house fire - STRUCTURE FIRE - 21 MATTHEWS PDE,CORINDI BEACH,COFFS HARBOUR CITY (NSW),2456 - [153.19,-30.02]',
        'Structure/building/house fire',
        'STRUCTURE FIRE',
        '21 MATTHEWS PDE,CORINDI BEACH,COFFS HARBOUR CITY (NSW),2456',
      ],
      [
        'CVFCO1 - 26-127023 - Truck fire - VEHICLE FIRE - PACIFIC HWY,MCPHILLIPS RD,HALFWAY CREEK,CLARENCE VALLEY (NSW),2460 - [153.13,-29.95]',
        'Truck fire',
        'VEHICLE FIRE',
        'PACIFIC HWY,MCPHILLIPS RD,HALFWAY CREEK,CLARENCE VALLEY (NSW),2460',
      ],
      [
        'CVCOPMA - 26-130285 - Assist Ambulance - ASSIST AMBOS - 98 SUSSEX ST,COPMANHURST,CLARENCE VALLEY (NSW),2460 - [152.77,-29.58]',
        'Assist Ambulance',
        'ASSIST AMBOS',
        '98 SUSSEX ST,COPMANHURST,CLARENCE VALLEY (NSW),2460',
      ],
      [
        'ISHELEN - 26-129982 - MVA persons trapped - MVA - M1 PRINCES MTWY (SOUTHBOUND),STANWELL TOPS,WOLLONGONG CITY (NSW),2508 - [150.95,-34.2]',
        'MVA persons trapped',
        'MVA',
        'M1 PRINCES MTWY (SOUTHBOUND),STANWELL TOPS,WOLLONGONG CITY (NSW),2508',
      ],
    ];
    for (const [msg, type, callClass, addr] of cases) {
      expect(parsePagerType(msg), msg).toEqual({ type, callClass });
      expect(parsePagerAddress(msg), msg).toBe(addr);
    }
  });

  it('a plain MVA type with no call class still reads its address', async () => {
    const { parsePagerType, parsePagerAddress } = await import('../../../src/sources/pager.js');
    const msg = 'SNCULBU - 26-126961 - MVA - CROSS ST,GREENBANK GR,CULBURRA BEACH,SHOALHAVEN CITY (NSW),2540 - [150.75,-34.93]';
    expect(parsePagerType(msg)).toEqual({ type: 'MVA', callClass: '' });
    expect(parsePagerAddress(msg)).toBe('CROSS ST,GREENBANK GR,CULBURRA BEACH,SHOALHAVEN CITY (NSW),2540');
  });

  it('parses SES rescue callouts (free text, not the CAD layout)', async () => {
    const { parsePagerType, parsePagerAddress } = await import('../../../src/sources/pager.js');
    const glr =
      'SEZKMA GLR at 79 LYNDHURST DRIVE, BOMADERRY, NSW. CAVALIER PDE MEDICAL GAIN ACCESS. 0055-6275 Call SOC 1800-817-623 09/09 21:13:56';
    expect(parsePagerType(glr)).toEqual({ type: 'General Land Rescue', callClass: '' });
    expect(parsePagerAddress(glr)).toBe('79 LYNDHURST DRIVE, BOMADERRY, NSW');
    const vr = '*TRN* - WOL VR at ENDEAVOUR DRIVE, WOLLONGONG, NSW. MALE FELL FROM CLIFF - NFI. (0015-7578) 23/11';
    expect(parsePagerType(vr).type).toBe('Vertical Rescue');
    expect(parsePagerAddress(vr)).toBe('ENDEAVOUR DRIVE, WOLLONGONG, NSW');
    const rcr = 'NEZGRF RCR at PACIFIC HIGHWAY, GLENUGIE NSW 2460. SBND 1 KM S, BIG RIVER WY CAR ROLLED PERSON TRAPPED. 0055-8081';
    expect(parsePagerType(rcr).type).toBe('Road Crash Rescue');
    expect(parsePagerAddress(rcr)).toBe('PACIFIC HIGHWAY, GLENUGIE NSW 2460');
    const assist =
      'Immediate SEZKMA 0055-7038 (ref ) require assistance at TRIPLE CARE FARM, 188 KNIGHTS HILL ROAD, KNIGHTS HILL, NSW. with MISSING PERSON SEARC 02/10 15:26:04';
    expect(parsePagerType(assist).type).toBe('Assistance - MISSING PERSON SEARC');
    expect(parsePagerAddress(assist)).toBe('TRIPLE CARE FARM, 188 KNIGHTS HILL ROAD, KNIGHTS HILL, NSW');
  });

  it('an SES stand-down is a stop, not a dispatch, but keeps its address', async () => {
    const { parsePagerType, parsePagerAddress, parsePagerStop } = await import('../../../src/sources/pager.js');
    const msg =
      'ACCESS GAINED - SES CAN STAND DOWN SEZKMA GLR at 79 LYNDHURST DRIVE, BOMADERRY, NSW. CAVALIER PDE. 0055-6275 REGARDS, SOC 09/09 21:20:13';
    expect(parsePagerStop(msg)).toBe(true);
    expect(parsePagerType(msg)).toEqual({ type: '', callClass: '' });
    expect(parsePagerAddress(msg)).toBe('79 LYNDHURST DRIVE, BOMADERRY, NSW');
  });

  it('reads the location from an RFS "Stop Message //" notice', async () => {
    const { parsePagerType, parsePagerAddress } = await import('../../../src/sources/pager.js');
    const msg = '26-127037 CVDO Stop Message // PACIFIC HWY NORTH PACIFIC TRL TABBIMOBLE - NNTA- THANKS FOR YOUR TURNOUT.';
    expect(parsePagerType(msg)).toEqual({ type: '', callClass: '' });
    expect(parsePagerAddress(msg)).toBe('PACIFIC HWY NORTH PACIFIC TRL TABBIMOBLE');
  });
});

describe('pager: FRNSW pages are placed at their station', () => {
  beforeEach(() => {
    fetchJsonMock.mockReset();
    delete configMock['PAGERMON_URL'];
    delete configMock['PAGERMON_API_KEY'];
  });

  it('pins at the TURNOUT station, falling back to the paged capcode, flagged location: station', async () => {
    configMock['PAGERMON_URL'] = 'http://pager.example/api/messages';
    fetchJsonMock.mockResolvedValueOnce({
      messages: [
        // Ingleburn's capcode receiving a Macquarie Fields (84) turnout.
        { id: 1, address: '0107911', agency: 'FRNSW', timestamp: 1700000000, message: 'FRINC TYPE: AFA TURNOUT: 84 INC: 187587-22092026' },
        // Same incident, second station: each keeps its own station pin.
        { id: 2, address: '0108611', agency: 'FRNSW', timestamp: 1700000001, message: 'FRINC TYPE: AFA TURNOUT: 86 INC: 187587-22092026' },
        // Truncated: no TURNOUT and no INC — capcode station, synthesised id.
        { id: 3, address: '0148411', agency: 'FRNSW', timestamp: 1700000002, message: 'FRINC TYPE: MEDICAL ACCES' },
        // RFS page with coords: unchanged, an incident location.
        { id: 4, address: '1234567', agency: 'RFS', timestamp: 1700000003, message: 'CVDO - 26-121910 - MVA - INCIDENT CALL - X ST - [151.2,-33.8]' },
      ],
    });
    const { fetchPager } = await import('../../../src/sources/pager.js');
    const out = await fetchPager();
    const byId = new Map(out.messages.map((m) => [String(m.id), m]));
    expect(out.count).toBe(4);

    const a = byId.get('1')!;
    expect([a.lat, a.lon]).toEqual([-33.985679, 150.890493]);
    expect(a.location).toBe('station');
    expect(a.station).toEqual({ number: '084', name: 'Macquarie Fields Fire Station', zone: 'MS3', via: 'turnout' });

    const b = byId.get('2')!;
    expect(b.station?.name).toBe('Penrith Fire Station');
    expect([b.lat, b.lon]).toEqual([-33.754858, 150.70228]);

    const c = byId.get('3')!;
    expect(c.station).toEqual({ number: '484', name: 'Wallsend Fire Station', zone: 'MN1', via: 'capcode' });
    expect(c.incident_id).toBe('noid-1700000002-0148411');

    const d = byId.get('4')!;
    expect(d.location).toBe('incident');
    expect(d.station).toBeNull();
  });
});

describe('pager: FRNSW station pages — what is and is not placed', () => {
  it('only a turnout is placed; admin traffic on a station capcode is not', async () => {
    const { pagerStationLocation } = await import('../../../src/sources/pager.js');
    expect(pagerStationLocation('FRINC TYPE: AFA TURNOUT: 86 INC: 1-1', '0108611', 'FRNSW')?.station.name).toBe(
      'Penrith Fire Station',
    );
    expect(pagerStationLocation('ALL STAFF RECALL TO STATION 0800', '0108611', 'FRNSW')).toBeNull();
    expect(pagerStationLocation('FRINC TYPE: AFA TURNOUT: 86 INC: 1-1', '0108611', 'NSWRFS')).toBeNull();
    expect(pagerStationLocation('FRINC TYPE: AFA TURNOUT: 999 INC: 1-1', '9999999', 'FRNSW')).toBeNull();
  });

  it('archives a station page with no position and no location key (logs and history read lat/lng as the incident)', async () => {
    const { pagerArchiveItems } = await import('../../../src/sources/pager.js');
    const station = {
      id: 1, incident_id: 'x', capcode: '0108611', alias: 'Penrith Fire Station - MW1', agency: 'FRNSW', source: '',
      message: 'FRINC TYPE: AFA TURNOUT: 86 INC: 1-1', type: 'AFA', call_class: 'TURNOUT', address_text: '', is_stop: false,
      lat: -33.754858, lon: 150.70228, location: 'station' as const,
      station: { number: '086', name: 'Penrith Fire Station', zone: 'MW1', via: 'turnout' as const },
      incident_time: null, timestamp: 1,
    };
    const incident = { ...station, id: 2, agency: 'NSWRFS', lat: -33.8, lon: 151.2, location: 'incident' as const, station: null };
    const rows = pagerArchiveItems({ messages: [station, incident], count: 2 }, 0, 'pager');
    expect(rows[0]!.lat).toBeNull();
    expect(rows[0]!.lng).toBeNull();
    expect(rows[0]!.data).not.toHaveProperty('location');
    expect((rows[0]!.data as Record<string, unknown>).lat).toBeNull();
    expect((rows[0]!.data as Record<string, unknown>).station).toEqual(station.station);
    expect([rows[1]!.lat, rows[1]!.lng]).toEqual([-33.8, 151.2]);
  });

  it('an SES address keeps an abbreviation with a full stop', async () => {
    const { parsePagerAddress } = await import('../../../src/sources/pager.js');
    expect(parsePagerAddress('SEZKMA VR at 12 CLIFF RD, MT. KEMBLA, NSW. MALE FELL. 0055-1 Call SOC')).toBe(
      '12 CLIFF RD, MT. KEMBLA, NSW',
    );
    expect(parsePagerAddress('SEZKMA VR at ELANORA ROAD, KIAMA HEIGHTS NSW 2533. KALANG RD GOAT. 0055-6294')).toBe(
      'ELANORA ROAD, KIAMA HEIGHTS NSW 2533',
    );
  });
});
