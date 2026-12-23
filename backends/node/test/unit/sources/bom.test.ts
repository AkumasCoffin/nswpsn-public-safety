/**
 * Unit tests for the BOM source fetcher.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const fetchTextMock = vi.fn();

vi.mock('../../../src/sources/shared/http.js', () => ({
  fetchText: fetchTextMock,
  fetchJson: vi.fn(),
  fetchRaw: vi.fn(),
  HttpError: class extends Error {},
}));

interface Item { title: string; link: string; at?: string }

const rss = (items: Item[] = []): string => `<?xml version="1.0" encoding="utf-8" ?>
<rss version="2.0"><channel><title>Weather Warnings</title>
${items.map((i) => `<item><title>${i.title}</title><link>${i.link}</link><pubDate>${i.at ?? 'Wed, 23 Dec 2026 11:00:15 GMT'}</pubDate></item>`).join('\n')}
</channel></rss>`;

const REG = 'http://reg.bom.gov.au';
const HAZARD = `${REG}/products/IDN21137.shtml`;
const SHEEP = `${REG}/nsw/warnings/sheep.shtml`;
const WIND = `${REG}/nsw/warnings/marinewind.shtml`;
const hazardTitle = `
                Coastal Hazard Warning

for
                parts of Hunter and Illawarra Forecast Districts.
            `;

/** As the feeds stood on 23 Dec 2026, cut down. */
const FEEDS: Record<string, Item[]> = {
  marine_nsw: [
    { title: '23/22:00 EDT Marine Wind Warning Summary for New South Wales', link: WIND },
    { title: `23/22:31 EDT ${hazardTitle}`, link: HAZARD },
  ],
  land_nsw: [
    { title: `23/22:31 EDT ${hazardTitle}`, link: HAZARD },
    { title: '23/22:32 EDT Warning to Sheep Graziers\nfor South Coast and Australian Capital Territory', link: SHEEP },
  ],
  act: [
    { title: hazardTitle, link: HAZARD },
    { title: 'Warning to Sheep Graziers\nfor South Coast and Australian Capital Territory', link: SHEEP },
  ],
  land_qld: [{ title: '23/19:25 EST Minor Flood Warning for the Mary River', link: `${REG}/qld/warnings/flood/mary-river.shtml` }],
};

const nameOf = (url: string): string => /warnings_(\w+)\.xml$/.exec(url)![1]!;

function serve(feeds: Record<string, Item[] | Error>): void {
  fetchTextMock.mockImplementation(async (url: string) => {
    const f = feeds[nameOf(url)];
    if (f instanceof Error) throw f;
    return rss(f);
  });
}

describe('bom.fetchBom', () => {
  beforeEach(async () => {
    fetchTextMock.mockReset();
    vi.useRealTimers();
    (await import('../../../src/sources/bom.js'))._resetBomFeeds();
  });

  it('reads the 15 separate feeds and none of the combined ones', async () => {
    serve(FEEDS);
    const { fetchBom } = await import('../../../src/sources/bom.js');
    await fetchBom();
    const asked = fetchTextMock.mock.calls.map((c) => c[0] as string);
    expect(new Set(asked).size).toBe(15);
    expect(asked.every((u) => /warnings_((land|marine)_(nsw|vic|qld|wa|sa|tas|nt)|act)\.xml$/.test(u))).toBe(true);
  });

  it('takes state and land/marine from the feed, and lists a shared warning once', async () => {
    serve(FEEDS);
    const { fetchBom } = await import('../../../src/sources/bom.js');
    const out = await fetchBom();
    expect(out.warnings.map((w) => [w.link, w.category, w.state, w.states, w.warningType])).toEqual([
      [WIND, 'marine', 'NSW', ['NSW'], 'Wind'],
      // In both of NSW's feeds, and the ACT's, which has no coast.
      [HAZARD, 'marine', 'NSW', ['NSW'], 'Coastal Hazard'],
      [SHEEP, 'land', 'NSW', ['NSW', 'ACT'], 'Sheep Graziers'],
      [`${REG}/qld/warnings/flood/mary-river.shtml`, 'land', 'QLD', ['QLD'], 'Flood'],
    ]);
    expect(out.counts).toEqual({ land: 2, marine: 2 });
    expect(out.count).toBe(4);
    expect(out.warnings[1]!.title).toBe('23/22:31 EDT Coastal Hazard Warning for parts of Hunter and Illawarra Forecast Districts.');
  });

  it('one feed down keeps its last warnings, for half an hour', async () => {
    vi.useFakeTimers({ now: Date.parse('2026-12-23T12:00:00Z'), toFake: ['Date'] });
    serve(FEEDS);
    const { fetchBom } = await import('../../../src/sources/bom.js');
    await fetchBom();

    serve({ ...FEEDS, land_qld: new Error('down') });
    vi.setSystemTime(Date.parse('2026-12-23T12:20:00Z'));
    const kept = await fetchBom();
    expect(kept.warnings.some((w) => w.state === 'QLD')).toBe(true);
    expect(kept.feeds.find((f) => f.state === 'QLD' && f.category === 'land')!.updatedAt).toBe('2026-12-23T12:00:00.000Z');

    vi.setSystemTime(Date.parse('2026-12-23T12:31:00Z'));
    const dropped = await fetchBom();
    expect(dropped.warnings.some((w) => w.state === 'QLD')).toBe(false);
    expect(dropped.warnings.some((w) => w.state === 'NSW')).toBe(true);
  });

  it('says which feeds have never been read, and keeps a coastal warning marine without its marine feed', async () => {
    serve({ ...FEEDS, marine_nsw: new Error('down') });
    const { fetchBom } = await import('../../../src/sources/bom.js');
    const out = await fetchBom();
    expect(out.feeds.filter((f) => f.updatedAt === null)).toEqual([{ state: 'NSW', category: 'marine', updatedAt: null }]);
    const hazard = out.warnings.find((w) => w.link === HAZARD);
    expect([hazard?.category, hazard?.states]).toEqual(['marine', ['NSW']]);
  });

  it('a page that is not a feed is a failure, not "no warnings"', async () => {
    fetchTextMock.mockResolvedValue('<html><body>Blocked</body></html>');
    const { fetchBom } = await import('../../../src/sources/bom.js');
    await expect(fetchBom()).rejects.toThrow('not a warnings feed');
  });

  it('throws when every feed fails', async () => {
    fetchTextMock.mockRejectedValue(new Error('upstream down'));
    const { fetchBom } = await import('../../../src/sources/bom.js');
    await expect(fetchBom()).rejects.toThrow('upstream down');
  });
});

describe('bom archive rows', () => {
  it('stores one row per state, each with its state', async () => {
    serve(FEEDS);
    const bom = await import('../../../src/sources/bom.js');
    const { getSource } = await import('../../../src/services/sourceRegistry.js');
    bom._resetBomFeeds();
    bom.default();
    const rows = getSource('bom_warnings')!.archiveItems!(await bom.fetchBom(), 1, 'bom_warnings');
    expect(rows.map((r) => [r.source, r.source_id, r.state, r.subcategory])).toEqual([
      ['bom_marine', WIND, 'NSW', 'Wind'],
      ['bom_marine', HAZARD, 'NSW', 'Coastal Hazard'],
      ['bom_land', SHEEP, 'NSW', 'Sheep Graziers'],
      ['bom_land', `${SHEEP}#ACT`, 'ACT', 'Sheep Graziers'],
      ['bom_land', `${REG}/qld/warnings/flood/mary-river.shtml`, 'QLD', 'Flood'],
    ]);
  });
});

describe('bom warning types', () => {
  it('are all offered by the alert catalog', async () => {
    const { WARNING_TYPES } = await import('../../../src/sources/bom.js');
    const { alertTypeDef } = await import('../../../src/services/alertCatalog.js');
    const offered = new Set(['bom_land', 'bom_marine'].flatMap((k) => alertTypeDef(k)!.subtypes!));
    expect(offered).toEqual(new Set(WARNING_TYPES.map(([, label]) => label)));
  });

  it('are not read out of a place name', async () => {
    const { extractBomWarningType } = await import('../../../src/sources/bom.js');
    expect(extractBomWarningType('Severe Weather Warning for Central Wheatbelt')).toBe('Severe Weather');
    expect(extractBomWarningType('Extreme Heat Warning')).toBe('Heat');
  });
});

describe('bom.getBomSeverity', () => {
  it('classifies by keyword priority', async () => {
    const { getBomSeverity } = await import('../../../src/sources/bom.js');
    expect(getBomSeverity('Severe Thunderstorm')).toBe('severe');
    expect(getBomSeverity('Flood Warning')).toBe('warning');
    expect(getBomSeverity('Heatwave Watch')).toBe('watch');
    expect(getBomSeverity('Advice only')).toBe('advice');
    expect(getBomSeverity('General notice')).toBe('info');
  });
});
