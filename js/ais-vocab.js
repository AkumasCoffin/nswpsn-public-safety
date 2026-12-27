/**
 * What kind of ship a MarineTraffic record is.
 *
 * SHIPTYPE is the coarse class (7 = cargo, 8 = tanker, ...) and decides the
 * pin's colour. GT_SHIPTYPE is a finer id with no published list; the names
 * below were worked out from live records on 27 December 2026, by known ships
 * and by the class and size each id carried. An id that could not be placed is
 * left out: its ship keeps its class and simply has no subtype. The earlier
 * table numbered these differently and drew cargo ships as tugs.
 *
 * Load order matters: this file must come before the page's own script.
 */
(function () {
  const SUBTYPES = {
    cargo: [
      { id: '6', name: 'Bulk carrier' },
      { id: '11', name: 'Container ship' },
      { id: '9', name: 'General cargo' },
      { id: '8', name: 'Ore carrier' },
      { id: '122', name: 'Vehicle carrier' },
      { id: '12', name: 'Ro-ro cargo' },
      { id: '21', name: 'Refrigerated cargo' },
      { id: '156', name: 'Self-discharging bulk carrier' },
    ],
    tanker: [
      { id: '17', name: 'Crude oil tanker' },
      { id: '88', name: 'Oil and chemical tanker' },
      { id: '71', name: 'Oil products tanker' },
      { id: '18', name: 'LNG tanker' },
      { id: '19', name: 'LPG tanker' },
      { id: '56', name: 'Floating storage' },
    ],
    passenger: [
      { id: '23', name: 'Passenger or cruise ship' },
      { id: '116', name: 'Ro-ro passenger ferry' },
      { id: '1', name: 'Passenger and cargo' },
    ],
    tug: [
      { id: '54', name: 'Tug' },
      { id: '2', name: 'Offshore supply' },
      { id: '36', name: 'Drill ship' },
    ],
    fishing: [
      { id: '37', name: 'Fishing vessel' },
      { id: '43', name: 'Trawler' },
    ],
    pleasure: [
      { id: '55', name: 'Yacht' },
    ],
  };
  const NAME = {}, CATEGORY = {};
  for (const [cat, list] of Object.entries(SUBTYPES)) {
    for (const s of list) { NAME[s.id] = s.name; CATEGORY[s.id] = cat; }
  }
  const BY_SHIPTYPE = { 2: 'fishing', 3: 'tug', 4: 'hsc', 5: 'navaid', 6: 'passenger', 7: 'cargo', 8: 'tanker', 9: 'pleasure' };
  const LABEL = {
    cargo: 'Cargo ship', tanker: 'Tanker', passenger: 'Passenger ship', hsc: 'High-speed craft',
    tug: 'Tug or special craft', fishing: 'Fishing vessel', pleasure: 'Pleasure craft',
    navaid: 'Navigation aid', unspecified: 'Vessel',
  };
  const LEVEL_1 = {
    DRY_CARGO: ['cargo', 'Cargo ship'], CONTAINER: ['cargo', 'Container ship'], RO_RO: ['cargo', 'Ro-ro ship'],
    TANKER: ['tanker', 'Tanker'], FISHING: ['fishing', 'Fishing vessel'], PASSENGER: ['passenger', 'Passenger ship'],
    PLEASURE_CRAFT: ['pleasure', 'Pleasure craft'], SERVICE: ['tug', 'Service vessel'],
    OFFSHORE: ['tug', 'Offshore vessel'], MILITARY: ['tug', 'Military vessel'],
  };

  const gt = (v) => String(v.GT_SHIPTYPE != null ? v.GT_SHIPTYPE : '');
  const typeName = (v) => String(v.TYPE_NAME || v.TYPE_SUMMARY || '').trim();
  const level1 = (v) => LEVEL_1[String(v.VESSEL_TYPE_LEVEL_1 || '').toUpperCase()];

  function byName(name) {
    const n = name.toLowerCase();
    if (/tanker/.test(n)) return 'tanker';
    if (/cargo/.test(n)) return 'cargo';
    if (/passenger|ferry/.test(n)) return 'passenger';
    if (/high.speed|hsc/.test(n)) return 'hsc';
    if (/tug|special|pilot/.test(n)) return 'tug';
    if (/fishing/.test(n)) return 'fishing';
    if (/pleasure|yacht|sailing/.test(n)) return 'pleasure';
    if (/navigation aid|navaid|aton/.test(n)) return 'navaid';
    return '';
  }

  /** cargo, tanker, passenger, hsc, tug, fishing, pleasure, navaid or unspecified. */
  function category(v) {
    const t = parseInt(v.SHIPTYPE != null ? v.SHIPTYPE : v.TYPE, 10);
    return BY_SHIPTYPE[t] || byName(typeName(v)) || (level1(v) || [])[0] || CATEGORY[gt(v)] || 'unspecified';
  }
  /** The GT_SHIPTYPE id when it is one we can name and it fits the ship's
   *  class; else ''. */
  function subtype(v) {
    const id = gt(v);
    return CATEGORY[id] && CATEGORY[id] === category(v) ? id : '';
  }
  /** What to call it: its subtype, else the feed's own words, else its class. */
  function kind(v) {
    const cat = category(v);
    const name = typeName(v);
    const l1 = level1(v);
    return NAME[subtype(v)]
      || (/unspecified|unknown/i.test(name) ? '' : name)
      || (l1 && l1[0] === cat ? l1[1] : '')
      || LABEL[cat];
  }

  /** AIS sends names in capitals. Words of one or two letters are initials
   *  ('CC PACIFIC'), so they stay that way. */
  const name = (s) => String(s || '').trim()
    .replace(/[A-Z]{3,}/g, (w) => w.charAt(0) + w.slice(1).toLowerCase());

  let countries = null;
  /** 'MH' as 'Marshall Islands'. */
  function flag(code) {
    const c = String(code || '').trim().toUpperCase();
    if (!/^[A-Z]{2}$/.test(c) || c === '--') return '';
    try {
      countries = countries || new Intl.DisplayNames(['en-AU'], { type: 'region' });
      const n = countries.of(c);
      return n === c ? '' : n;
    } catch (e) { return ''; }
  }

  window.AisVocab = { SUBTYPES, category, subtype, kind, name, flag };
})();
