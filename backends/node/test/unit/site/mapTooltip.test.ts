/**
 * The map's tooltip and ship vocabulary scripts (js/, no build step), run as
 * the browser runs them: a plain script that hangs a global off `window`.
 */
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';
import { describe, expect, it } from 'vitest';

function load(file: string): Record<string, any> {
  const window: Record<string, any> = {};
  const path = fileURLToPath(new URL(`../../../../../js/${file}`, import.meta.url));
  vm.runInNewContext(readFileSync(path, 'utf8'), { window, Date, Intl });
  return window;
}
const T = load('map-tooltip.js')['MapTip'];
const Ais = load('ais-vocab.js')['AisVocab'];
const NOW = new Date(2026, 11, 27, 14, 0).getTime();

describe('MapTip text', () => {
  it('drops markup, decodes entities once more after it, and keeps line breaks', () => {
    expect(T.text('Closed.<br>\n7 am &ndash; 6 pm<p>Class 1,2 &amp; 3</p>')).toBe('Closed.\n7 am – 6 pmClass 1,2 & 3');
    expect(T.text('&lt;b&gt;Hi&lt;/b&gt;')).toBe('Hi');
    expect(T.clean('a<br>b')).toBe('a b');
    expect(T.text('wind < 5 and > 2')).toBe('wind < 5 and > 2');
  });

  it('treats the words feeds use for nothing as nothing', () => {
    for (const v of [null, undefined, '', 'null', 'None', 'N/A', 'undefined', 'Nil', '-', 'Unknown']) {
      expect(T.text(v)).toBe('');
    }
  });

  it('writes shouted and underscored places in title case', () => {
    expect(T.place('WILGA ROAD KOORLONG, RED CLIFFS')).toBe('Wilga Road Koorlong, Red Cliffs');
    expect(T.place("O'BRIEN ST, MCDONALD FLAT, SHIRE OF DENMARK, WA")).toBe("O'Brien St, McDonald Flat, Shire of Denmark, WA");
    expect(T.place('Denman_prospect')).toBe('Denman Prospect');
    expect(T.place('Unknown, BAREE')).toBe('Baree');
    expect(T.roads('Main Rd / MAIN RD / Side St')).toBe('Main Rd / Side St');
  });

  it('escapes whatever a feed sends', () => {
    const html = T.tip({ color: 'red" onload="x', title: '"><img src=x>', kind: 'a & b' }, [
      T.lead('<script>1</script>x'), T.rows([['L', '" onclick="']]), T.card('#fff', { text: '5 < 6' }),
    ]);
    expect(html).not.toMatch(/<img|<script|onload/);
    expect(html).toContain('a &amp; b');
    expect(html).toContain('&quot; onclick=&quot;');
    expect(T.image('javascript:alert(1)')).toBe('');
  });
});

describe('MapTip time', () => {
  it('reads ISO strings, and unix seconds or milliseconds in any form', () => {
    const ms = Date.UTC(2026, 11, 3, 12);
    for (const v of [new Date(ms).toISOString(), ms, String(ms), ms / 1000, String(ms / 1000)]) {
      expect(T.date(v)?.getTime()).toBe(ms);
    }
    expect(T.date('soon')).toBeNull();
    expect(T.date('')).toBeNull();
  });

  it('shows the time near now, the date further out, and the year when it differs', () => {
    expect(T.when(new Date(2026, 11, 26, 17, 9), NOW)).toBe('26 Dec, 5:09 pm');
    expect(T.when(new Date(2027, 3, 30, 17, 0), NOW)).toBe('30 Apr 2027');
    expect(T.short(new Date(2026, 11, 27, 9, 5), NOW)).toBe('9:05 am');
    expect(T.short(new Date(2026, 11, 24, 9, 5), NOW)).toBe('24 Dec');
  });

  it('says how long ago, and nothing for the future', () => {
    const at = (min: number) => T.ago(NOW - min * 60000, NOW);
    expect([at(0), at(5), at(125), at(1440), at(3000)]).toEqual(['just now', '5 min ago', '2 h ago', '1 day ago', '2 days ago']);
    expect(at(-5)).toBe('');
    expect(T.span(NOW, NOW + 5 * 3600000)).toBe('5 hours');
  });
});

describe('MapTip.road', () => {
  it('heads a Live Traffic record with its road and drops the empty fields', () => {
    const r = T.road({
      mainCategory: 'SCHEDULED ROADWORK', subCategory: 'null', title: 'SCHEDULED ROADWORK', roads: 'Putty Road Colo Heights',
      state: 'NSW', speedLimit: '-1', expectedDelay: '-1', lastUpdated: String(new Date(2025, 11, 31, 12).getTime()),
      otherAdvice: 'Reduce speed', adviceB: 'reduce speed', crossStreet: 'A St', secondLocation: 'B St', locationQualifier: 'between',
      periods: [{ fromDay: 'Weekdays', startTime: '7:00am', finishTime: '5:00pm', direction: 'Both directions', roadextent: 'Affected' }],
    }, NOW);
    expect(r).toMatchObject({ place: 'Putty Road Colo Heights', kind: 'Scheduled roadwork, NSW', lead: 'Both directions', advice: 'Reduce speed' });
    expect(r.facts.filter((f: string[]) => f[1])).toEqual([]);
    expect(r.updated).toBe('31 Dec 2025');
    expect(r.rows).toContainEqual(['Between', 'A St and B St']);
    expect(r.rows).toContainEqual(['Hours', 'Weekdays, 7:00 am to 5:00 pm']);
  });

  it('splits the road from the hours in an ACT record', () => {
    const r = T.road({
      mainCategory: 'Road closure', title: 'TTE25-DPS-8112 Parliament House', state: 'ACT',
      roads: 'Melbourne Avenue (west side car park): from State Circle to Parliament Drive.<br>\n7 am - 6 pm as required.',
    }, NOW);
    expect(r.place).toBe('Melbourne Avenue');
    expect(r.lead).toBe('Parliament House');
    expect(r.where).toMatch(/^Melbourne Avenue \(west.*\n7 am - 6 pm/);
  });

  it('leads with a title only when it adds to the category', () => {
    expect(T.road({ mainCategory: 'Hazard', subCategory: 'Road damage', title: 'Hazard: Road damage', roads: 'A Rd' }).lead).toBe('');
    expect(T.road({ mainCategory: 'SPECIAL EVENT', subCategory: 'N/A', title: "New Year's Eve", roads: 'A Rd' }))
      .toMatchObject({ lead: "New Year's Eve", kind: 'Special event' });
  });
});

describe('MapTip.patrol', () => {
  it('keeps the status now and the hours today apart', () => {
    expect(T.patrol('Unpatrolled', true, '09:00', '17:30')).toBe('Patrolled today 9 am to 5:30 pm, not right now');
    expect(T.patrol('Closed', true, '09:00', '17:00')).toBe('Closed');
    expect(T.patrol('Open', true, '09:00', '17:00')).toBe('Patrolled today 9 am to 5 pm');
    expect(T.patrol('Unpatrolled', false)).toBe('Not patrolled');
    expect(T.patrol('Unknown', false)).toBe('');
  });
});

describe('MapTip.position', () => {
  const box = { w: 340, h: 300, W: 1200, H: 800, top: 100 };
  it('opens above, and below when the toolbar is in the way', () => {
    expect(T.position({ ...box, x: 600, y: 600 })).toMatchObject({ side: 'above', left: 430, top: 290, arrow: 170 });
    expect(T.position({ ...box, x: 600, y: 300 })).toMatchObject({ side: 'below', top: 310 });
  });
  it('goes to the side when it fits neither way, and always stays inside', () => {
    expect(T.position({ ...box, h: 600, x: 300, y: 400 })).toMatchObject({ side: 'right', left: 310 });
    expect(T.position({ ...box, h: 600, x: 900, y: 400 })).toMatchObject({ side: 'left', left: 550 });
    for (const x of [0, 5, 600, 1200]) {
      for (const y of [0, 100, 400, 800]) {
        const p = T.position({ ...box, x, y });
        expect(p.left).toBeGreaterThanOrEqual(8);
        expect(p.left + box.w).toBeLessThanOrEqual(1192);
        expect(p.top).toBeGreaterThanOrEqual(108);
        expect(p.top + box.h).toBeLessThanOrEqual(792);
      }
    }
  });
});

describe('MapTip.ink', () => {
  it('writes dark on light headers and white on dark ones', () => {
    expect(T.ink('#FFD44F')).toBe('#0b1220');
    expect(T.ink('#005AA3')).toBe('#ffffff');
    expect(T.ink('#c0111f')).toBe('#ffffff');
  });
});

describe('AisVocab', () => {
  it('trusts the ship class over the subtype id', () => {
    const bulk = { SHIPTYPE: '7', GT_SHIPTYPE: '6', VESSEL_TYPE_LEVEL_1: 'DRY_CARGO' };
    expect([Ais.category(bulk), Ais.subtype(bulk), Ais.kind(bulk)]).toEqual(['cargo', '6', 'Bulk carrier']);
    // The old table called 2, 6 and 11 tugs.
    expect(Ais.category({ SHIPTYPE: '7', GT_SHIPTYPE: '11' })).toBe('cargo');
    // A subtype that disagrees with the class is not used.
    expect(Ais.subtype({ SHIPTYPE: '8', GT_SHIPTYPE: '6' })).toBe('');
    expect(Ais.kind({ SHIPTYPE: '8', GT_SHIPTYPE: '6' })).toBe('Tanker');
  });
  it('falls back through the feed words to a plain class', () => {
    expect(Ais.kind({ SHIPTYPE: '7', GT_SHIPTYPE: '999', VESSEL_TYPE_LEVEL_1: 'CONTAINER' })).toBe('Container ship');
    expect(Ais.category({ SHIPTYPE: '0', TYPE_NAME: 'Fishing' })).toBe('fishing');
    expect(Ais.kind({ SHIPTYPE: '1' })).toBe('Vessel');
  });
  it('names each subtype id once', () => {
    const ids = Object.values<any[]>(Ais.SUBTYPES).flat().map((s) => s.id);
    expect(new Set(ids).size).toBe(ids.length);
  });
  it('spells out flags', () => {
    expect(Ais.flag('MH')).toBe('Marshall Islands');
    expect(Ais.flag('--')).toBe('');
    expect(Ais.name('CC PACIFIC')).toBe('CC Pacific');
  });
});
