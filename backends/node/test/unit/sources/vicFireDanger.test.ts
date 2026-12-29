/**
 * Victorian fire danger ratings: the CFA feed, its backup, and the date
 * handling that keeps yesterday's forecast from being shown as today's.
 */
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { readFileSync } from 'node:fs';
import { Hono } from 'hono';

const { fetchText, fetchJson } = vi.hoisted(() => ({ fetchText: vi.fn(), fetchJson: vi.fn() }));
vi.mock('../../../src/sources/shared/http.js', () => ({
  fetchText,
  fetchJson,
  HttpError: class HttpError extends Error {},
}));

import {
  _resetVicFireDanger, parseCfaForecast, VIC_FIRE_DISTRICTS, vicFireDanger,
} from '../../../src/sources/vicFireDanger.js';
import { fetchVicEmergency } from '../../../src/sources/vicEmergency.js';

const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
/** One day as the CFA writes it: bans, then ratings, each "District: value<br>". */
const item = (title: string, danger: string, ban: string, districts: readonly string[] = VIC_FIRE_DISTRICTS) =>
  `<item><title>${title}</title><description>${esc(
    `<p>Today has been declared a day of Total Fire Ban. From 12:01 AM.</p><p>${districts.map((d) => `${d}: ${ban}<br>`).join('')}</p>`
    + `<p>Fire Danger Ratings<br/>Bureau of Meteorology forecast issued at: Tuesday, 29 December 2026 05:30 AM</p><p>${districts.map((d) => `${d}: ${d === 'Mallee' ? 'CATASTROPHIC' : danger}<br>`).join('')}</p>`,
  )}</description></item>`;
const YES = 'YES - TOTAL FIRE BAN IN FORCE';
const NO = 'NO - RESTRICTIONS MAY APPLY';
const rss = (...items: string[]) => `<?xml version="1.0"?><rss version="2.0"><channel><title>CFA</title>${items.join('')}</channel></rss>`;
const FEED = rss(item('Tuesday, 29 December 2026', 'EXTREME', YES), item('Wednesday, 30 December 2026', 'HIGH', NO));

/** VicEmergency's block for 29 and 30 December (dates are Melbourne midnight in UTC). */
const every = (v: string) => Object.fromEntries(VIC_FIRE_DISTRICTS.map((d) => [d, v]));
const CONDITIONS = {
  forecasts: [
    { date: '2026-12-28T13:00:00.000Z', fdr: every('MODERATE'), tfb: every(NO) },
    { date: '2026-12-29T13:00:00.000Z', fdr: every('HIGH'), tfb: every(YES) },
  ],
};
const pollVic = async (conditions: unknown) => {
  fetchJson.mockResolvedValueOnce({ type: 'FeatureCollection', properties: { conditions }, features: [] });
  await fetchVicEmergency();
};

beforeEach(async () => {
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(new Date('2026-12-29T05:00:00Z')); // 4 pm in Melbourne
  fetchText.mockReset();
  fetchJson.mockReset();
  _resetVicFireDanger();
  await pollVic({ forecasts: [] });
});
afterEach(() => {
  vi.useRealTimers();
});

describe('vicFireDanger', () => {
  it('reads each district for today and tomorrow from the CFA', async () => {
    fetchText.mockResolvedValue(FEED);
    const r = await vicFireDanger();
    expect(r.source).toBe('cfa');
    expect(r.ratings.map((x) => x.district)).toEqual([...VIC_FIRE_DISTRICTS]);
    expect(r.ratings.find((x) => x.district === 'Mallee')!.danger_today).toBe('CATASTROPHIC');
    expect(r.ratings.find((x) => x.district === 'West and South Gippsland')).toEqual({
      district: 'West and South Gippsland', state: 'VIC',
      danger_today: 'EXTREME', danger_tomorrow: 'HIGH', fire_ban_today: true, fire_ban_tomorrow: false,
    });
    await vicFireDanger();
    expect(fetchText).toHaveBeenCalledTimes(1); // held for ten minutes
  });

  it('moves to the next day at midnight in Melbourne without a new read', async () => {
    vi.setSystemTime(new Date('2026-12-29T12:55:00Z')); // 11:55 pm
    fetchText.mockResolvedValue(FEED);
    expect((await vicFireDanger()).ratings[0]!.danger_today).toBe('EXTREME');
    vi.setSystemTime(new Date('2026-12-29T13:01:00Z')); // 12:01 am
    const r = (await vicFireDanger()).ratings[0]!;
    expect(fetchText).toHaveBeenCalledTimes(1);
    // A day the feed did not carry is "no rating" and an unknown ban, not a "no".
    expect(r).toMatchObject({ danger_today: 'HIGH', fire_ban_today: false, danger_tomorrow: 'NONE', fire_ban_tomorrow: null });
  });

  it('leaves a ban it cannot read as unknown, and an unknown rating as none', () => {
    const day = parseCfaForecast(rss(item('Tuesday, 29 December 2026', 'NO FORECAST', 'TO BE ADVISED'))).get('2026-12-29')!;
    expect(day.get('Central')).toEqual({ danger: 'NONE', ban: null });
  });

  it('falls back to VicEmergency when the CFA is down or missing a district', async () => {
    await pollVic(CONDITIONS);
    for (const answer of [
      () => fetchText.mockRejectedValue(new Error('down')),
      () => fetchText.mockResolvedValue(rss(item('Tuesday, 29 December 2026', 'EXTREME', YES, ['Central']))),
    ]) {
      _resetVicFireDanger();
      answer();
      const r = await vicFireDanger();
      expect(r.source).toBe('vic_emergency');
      expect(r.ratings[0]).toMatchObject({ danger_today: 'MODERATE', danger_tomorrow: 'HIGH', fire_ban_today: false, fire_ban_tomorrow: true });
    }
  });

  it("does not pass off another day's forecast as today's", async () => {
    fetchText.mockResolvedValue(rss(item('Monday, 28 December 2026', 'EXTREME', YES)));
    await expect(vicFireDanger()).rejects.toThrow(/no source has today/);
  });

  it('answers the route, with a 503 when nothing can be read', async () => {
    const { vicEmergencyRouter } = await import('../../../src/api/vic-emergency.js');
    const app = new Hono().route('/', vicEmergencyRouter);
    fetchText.mockRejectedValue(new Error('down'));
    expect((await app.request('/api/vic-emergency/fire-danger')).status).toBe(503);
    _resetVicFireDanger();
    fetchText.mockResolvedValue(FEED);
    const res = await app.request('/api/vic-emergency/fire-danger');
    expect(res.status).toBe(200);
    expect(((await res.json()) as { ratings: unknown[] }).ratings).toHaveLength(9);
  });
});

describe('the Victorian district outlines the map colours', () => {
  it('has the nine districts under the names the feeds use', () => {
    const file = new URL('../../../../../external-data/boundaries/vic-fire-districts.geojson', import.meta.url);
    const { features } = JSON.parse(readFileSync(file, 'utf8')) as { features: Array<{ properties: { name: string } }> };
    expect(features.map((f) => f.properties.name).sort()).toEqual([...VIC_FIRE_DISTRICTS].sort());
  });
});
