/**
 * The look of every map tooltip, and the text cleaning they share.
 *
 * Each layer's builder in map.html says what goes in; this file owns how it
 * is laid out: a solid colour header, a grid of short facts, tinted cards for
 * warnings and advice, and label/value rows. The styles are the `.tt` rules
 * in map.html. They are not scoped to .leaflet-tooltip, because phones show
 * the same HTML in #mobile-tip-card.
 *
 * Every part escapes what it is given. Only `html` parts are passed through.
 *
 * Load order matters: this file must come before the page's own script.
 */
(function () {
  const esc = (s) => String(s == null ? '' : s)
    .replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  // ---------- Text ----------

  const ENTITIES = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ', ndash: '–', mdash: '—', rsquo: '’', lsquo: '‘', rdquo: '”', ldquo: '“', bull: '•', deg: '°' };
  function decode(s) {
    return s
      .replace(/&#x([0-9a-f]{1,6});/gi, (m, h) => fromCode(parseInt(h, 16), m))
      .replace(/&#(\d{1,7});/g, (m, d) => fromCode(Number(d), m))
      .replace(/&([a-z]+);/gi, (m, n) => ENTITIES[n.toLowerCase()] || m);
  }
  const fromCode = (n, raw) => (n > 0 && n <= 0x10ffff ? String.fromCodePoint(n) : raw);

  /** Feed text with its markup removed; line breaks are kept. The feeds also
   *  write an absent value as a word, which comes back as ''. */
  function text(v) {
    if (v == null) return '';
    let s = decode(String(v));
    s = s.replace(/<br\s*\/?>|<\/(?:p|div|li|h\d|tr)>/gi, '\n').replace(/<\/?[a-z][^>]*>/gi, '');
    s = decode(s).replace(/[^\S\n]+/g, ' ').replace(/ ?\n ?/g, '\n').replace(/\n{2,}/g, '\n').trim();
    return /^(?:null|undefined|none|n\/a|nil|unknown|-+|—)$/i.test(s) ? '' : s;
  }
  /** The same on one line, for titles and short values. */
  const clean = (v) => text(v).replace(/\n/g, ' ');

  const KEEP_CAPS = new Set(['NSW', 'VIC', 'QLD', 'SA', 'WA', 'TAS', 'NT', 'ACT', 'CBD', 'RAAF', 'RSL', 'II', 'III']);
  const SMALL = new Set(['OF', 'THE', 'AND', 'AT', 'TO', 'IN', 'ON']);
  /** Place names that arrive SHOUTED or with_underscores, in title case. A
   *  part that already has lower-case letters is left as its feed wrote it. */
  function place(v) {
    const raw = clean(v).replace(/^\w+$/, (w) => (w.includes('_') ? w.toUpperCase() : w));
    return raw.replace(/_/g, ' ').split(',')
      .map((p) => p.trim())
      .filter((p) => p && !/^(?:unknown|unnamed)$/i.test(p))
      .map((p) => (/[a-z]/.test(p) ? p.charAt(0).toUpperCase() + p.slice(1) : titleCase(p)))
      .join(', ');
  }
  function titleCase(p) {
    return p.replace(/[A-Z'’]+/g, (w, i) => {
      if (KEEP_CAPS.has(w) || (w.length === 1)) return w;
      if (/\d/.test(p.charAt(i - 1)) || /\d/.test(p.charAt(i + w.length))) return /^(?:ST|ND|RD|TH)$/.test(w) ? w.toLowerCase() : w;
      if (i > 0 && SMALL.has(w)) return w.toLowerCase();
      const t = w.charAt(0) + w.slice(1).toLowerCase();
      return t.replace(/^Mc(.)/, (m, c) => 'Mc' + c.toUpperCase()).replace(/^([OD])(['’])(.)/, (m, a, q, c) => a + q + c.toUpperCase());
    });
  }
  /** 'A Road / A Road / B Road' names each road once. */
  function roads(v) {
    const seen = new Set();
    return place(v).split(' / ').filter((r) => {
      const k = r.trim().toLowerCase();
      return k && !seen.has(k) && seen.add(k);
    }).join(' / ');
  }
  const sentence = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1) : '');
  /** A feed's category key ('SCHEDULED ROADWORK', 'buildingConstruction') as words. */
  const label = (v) => sentence(clean(v).replace(/([a-z])([A-Z])/g, '$1 $2').replace(/_/g, ' ').toLowerCase());
  /** One place for the count and its noun. */
  const plural = (n, one, many) => `${Number(n).toLocaleString('en-AU')} ${Number(n) === 1 ? one : many || one + 's'}`;

  // ---------- Time ----------

  /** A Date from an ISO string, or unix seconds or milliseconds, as a number
   *  or a string of digits (Live Traffic NSW sends "1796341383000"). */
  function date(v) {
    if (v == null || v === '') return null;
    const n = typeof v === 'number' ? v : /^\d{9,14}$/.test(String(v).trim()) ? Number(v) : NaN;
    const d = v instanceof Date ? v : new Date(Number.isFinite(n) ? (n < 1e11 ? n * 1000 : n) : v);
    return isNaN(d.getTime()) ? null : d;
  }
  const clock = (d) => d.toLocaleTimeString('en-AU', { hour: 'numeric', minute: '2-digit', hour12: true }).toLowerCase();
  const day = (d, now) => d.toLocaleDateString('en-AU', d.getFullYear() === new Date(now).getFullYear()
    ? { day: 'numeric', month: 'short' } : { day: 'numeric', month: 'short', year: 'numeric' });

  /** '27 Dec, 5:09 pm'. The time is left off dates over 60 days away. */
  function when(v, now = Date.now()) {
    const d = date(v);
    if (!d) return '';
    return Math.abs(d - now) > 60 * 86400000 ? day(d, now) : `${day(d, now)}, ${clock(d)}`;
  }
  /** The time if it is today, else the date. For the corner of a tooltip. */
  function short(v, now = Date.now()) {
    const d = date(v);
    if (!d) return '';
    return d.toDateString() === new Date(now).toDateString() ? clock(d) : day(d, now);
  }
  /** '5 min ago', '3 h ago', '2 days ago'; the date once it is over a month
   *  old, and '' for a time in the future. */
  function ago(v, now = Date.now()) {
    const d = date(v);
    if (!d || d > now) return '';
    const m = Math.floor((now - d) / 60000);
    if (m < 1) return 'just now';
    if (m < 60) return `${m} min ago`;
    if (m < 1440) return `${Math.floor(m / 60)} h ago`;
    const days = Math.floor(m / 1440);
    return days <= 30 ? `${plural(days, 'day')} ago` : day(d, now);
  }
  /** How long between two times: '45 min', '5 hours', '3 days'. */
  function span(a, b) {
    const x = date(a), y = date(b);
    if (!x || !y || y <= x) return '';
    const m = Math.round((y - x) / 60000);
    if (m < 60) return `${m} min`;
    const h = Math.round(m / 60);
    return h < 48 ? plural(h, 'hour') : plural(Math.round(h / 24), 'day');
  }
  /** '09:00' or '17:30:00' as '9 am', '5:30 pm'; anything else as it came. */
  function hour(v) {
    const m = /^(\d{1,2}):(\d{2})(?::\d{2})?$/.exec(String(v || '').trim());
    if (!m || m[1] > 23) return clean(v);
    const h = Number(m[1]);
    return `${h % 12 || 12}${m[2] === '00' ? '' : ':' + m[2]} ${h < 12 ? 'am' : 'pm'}`;
  }

  // ---------- Places and directions ----------

  const COMPASS = { N: 'North', S: 'South', E: 'East', W: 'West' };
  /** 'N-E' and 'NE' as 'North-east'; words are left alone. */
  function direction(v) {
    const s = clean(v);
    const m = /^([NS])-?([EW])$/i.exec(s);
    if (m) return `${COMPASS[m[1].toUpperCase()]}-${COMPASS[m[2].toUpperCase()].toLowerCase()}`;
    return COMPASS[s.toUpperCase()] || sentence(s);
  }
  const REGIONS = {
    SYD_MET: 'Sydney', SYD_NORTH: 'Sydney north', SYD_SOUTH: 'Sydney south', SYD_WEST: 'Sydney west',
    REG_NORTH: 'Regional north', REG_SOUTH: 'Regional south', REG_WEST: 'Regional west',
  };
  const region = (v) => REGIONS[clean(v)] || place(v);

  // ---------- Parts ----------

  const COLOUR = /^(?:#[0-9a-f]{3,8}|rgba?\([\d., %]+\))$/i;
  const colour = (c) => (COLOUR.test(String(c || '').trim()) ? String(c).trim() : '#94a3b8');
  /** Dark or white text, whichever contrasts more with a header colour. */
  function ink(c) {
    let hex = colour(c).replace('#', '');
    if (/^rgb/.test(hex)) return '#0b1220';
    if (hex.length < 6) hex = hex.replace(/./g, '$&$&');
    const [r, g, b] = [0, 2, 4].map((i) => {
      const x = parseInt(hex.slice(i, i + 2), 16) / 255;
      return x <= 0.03928 ? x / 12.92 : ((x + 0.055) / 1.055) ** 2.4;
    });
    return 0.2126 * r + 0.7152 * g + 0.0722 * b > 0.19 ? '#0b1220' : '#ffffff';
  }
  const icon = (i) => (i ? `<i class="fa-solid ${esc(i)}"></i>` : '');

  /** The headline under the header, with a time in the corner. */
  function lead(t, corner) {
    const a = clean(t), b = clean(corner);
    return a || b ? `<div class="tt-lead"><b>${esc(a)}</b>${b ? `<em>${esc(b)}</em>` : ''}</div>` : '';
  }
  /** Short facts side by side: [[label, value, colour?]]. Empty ones are
   *  dropped, and what is left fills whole rows of up to three. */
  function grid(facts) {
    const f = facts.map(([l, v, c]) => [l, clean(v), c]).filter((x) => x[1]);
    if (!f.length) return '';
    // Three columns only hold short values.
    const cols = f.length === 4 || f.some((x) => x[1].length > 11) ? Math.min(2, f.length) : Math.min(3, f.length);
    return `<div class="tt-grid" style="--cols:${cols}">${f.map(([l, v, c], i) => {
      const last = i === f.length - 1 ? cols - (i % cols) : 1;
      return `<div${last > 1 ? ` style="grid-column:span ${last}"` : ''}><span>${esc(l)}</span><b${c ? ` style="color:${colour(c)}"` : ''}>${esc(v)}</b></div>`;
    }).join('')}</div>`;
  }
  /** A tinted card: { label, title, text, icon }. */
  function card(c, o) {
    const t = clean(o.title), body = text(o.text);
    if (!t && !body && !o.html) return '';
    return `<div class="tt-card" style="--k:${colour(c)}">${o.label ? `<span class="tt-lb">${esc(o.label)}</span>` : ''}`
      + (t ? `<b>${icon(o.icon)}${esc(t)}</b>` : '')
      + (body ? `<p class="tt-clamp">${esc(body)}</p>` : '') + (o.html || '') + '</div>';
  }
  /** Label and value lines: [[label, value]]. Empty ones are dropped. */
  function rows(list) {
    const r = list.map(([l, v]) => [l, clean(v)]).filter((x) => x[1]);
    return r.length ? `<div class="tt-rows">${r.map(([l, v]) => `<div><span>${esc(l)}</span><span>${esc(v)}</span></div>`).join('')}</div>` : '';
  }
  const note = (t) => (clean(t) ? `<div class="tt-note">${esc(clean(t))}</div>` : '');
  /** A live picture. The class and data attributes are what the 15 s camera
   *  refresher in map.html looks for. */
  function image(url, o = {}) {
    if (!/^https?:\/\//i.test(url || '') && !/^\/(?!\/)/.test(url || '')) return '';
    const src = o.live ? url + (url.includes('?') ? '&' : '?') + '_t=' + Date.now() : url;
    return `<img class="tt-img${o.live ? ' camera-live-img' : ''}" alt=""`
      + (o.live ? ` data-base-url="${esc(url)}"` : '') + (o.direct ? ' data-direct="1"' : '')
      + ` src="${esc(src)}" onerror="this.style.display='none'">`;
  }

  /** The whole tooltip. `full` marks a layer whose pins open no panel: text
   *  that was cut short is then offered on click. */
  function tip(o, parts) {
    const c = colour(o.color);
    const kind = clean(o.kind);
    return `<div class="tt" style="--h:${c};--ink:${ink(c)}"${o.full ? ' data-full="1"' : ''}>`
      + `<div class="tt-hd">${o.iconHtml || icon(o.icon)}<div><b>${esc(clean(o.title))}</b>${kind ? `<small>${esc(kind)}</small>` : ''}</div></div>`
      + `<div class="tt-bd">${(parts || []).filter(Boolean).join('')}`
      + (o.full ? '<div class="tt-note tt-more">Click for the full text.</div>' : '')
      + '</div></div>';
  }

  // ---------- Road records ----------

  // Titles that only repeat the category, which the header already says.
  const GENERIC = /^(?:(?:scheduled|emergency|planned|general|24 ?hr) )?(?:road ?works?(?: maintenance)?|maintenance|incident|hazard|flood(?:ing)?|crash|breakdown|council|major event|special event|changed traffic conditions|traffic hazard)$/i;
  const DAY = { Monday: 'Mon', Tuesday: 'Tue', Wednesday: 'Wed', Thursday: 'Thu', Friday: 'Fri', Saturday: 'Sat', Sunday: 'Sun' };
  const realNumber = (v) => (Number(v) > 0 ? Number(v) : null);

  /** Live Traffic's periods as text: 'Weekdays 7:00 am to 5:00 pm'. */
  function schedule(periods) {
    const out = [];
    for (const p of Array.isArray(periods) ? periods : []) {
      const from = clean(p.fromDay).replace(/^Every Day$/, 'Every day'), to = clean(p.toDay);
      const days = to && to !== from ? `${DAY[from] || from} to ${DAY[to] || to}` : from;
      const t = (x) => clean(x).replace(/(\d)([ap]m)/i, '$1 $2');
      const a = t(p.startTime), b = t(p.finishTime);
      const s = [days, a && b ? `${a} to ${b}` : a].filter(Boolean).join(', ');
      if (s && !out.includes(s)) out.push(s);
    }
    return out.slice(0, 3).join('; ') + (out.length > 3 ? '…' : '');
  }

  /**
   * A road record (roadwork, hazard, event, flooded road) as the fields its
   * tooltip shows. The feeds disagree on what `title` and `roads` hold, so
   * the header is always the place and the title only leads when it says
   * more than the category does.
   */
  function road(p, now = Date.now()) {
    const kindRaw = clean(p.subCategory) || clean(p.mainCategory) || clean(p.type);
    let kind = label(kindRaw);
    // The ACT writes the hours, and which side of the road, into `roads`.
    const [first, ...rest] = text(p.roads).split('\n');
    let name = roads(first), where = '';
    const cut = /^(.{4,60}?)(?:\s*\([^)]*\))?(?::\s|\s+(?:both directions|between|from)\s)/i.exec(first);
    if (cut && first.length > 60) { name = roads(cut[1]); where = first; }
    const details = [where, ...rest].filter(Boolean).join('\n');

    let title = clean(p.title) || clean(p.displayName);
    const main = clean(p.mainCategory);
    // 'Hazard: Road damage', 'SCHEDULED ROADWORK Maintenance'.
    if (main && title.toLowerCase().startsWith(main.toLowerCase())) title = title.slice(main.length).replace(/^[\s:,-]+/, '');
    if (GENERIC.test(title) || title.toLowerCase() === kindRaw.toLowerCase() || /^[A-Z0-9]{1,5}$/.test(title)) title = '';
    // The ACT opens its titles with a permit number.
    title = title.replace(/^[A-Z]{2,4}\d{2}-[A-Z]{2,4}-\d+\s+/, '');
    if (title && title === title.toUpperCase()) title = label(title);
    const place1 = name || region(p.suburb || p.region);
    if (title && title.toLowerCase() === place1.toLowerCase()) title = '';

    const periods = Array.isArray(p.periods) ? p.periods : [];
    const closed = periods.find((x) => /^closed$/i.test(clean(x.roadextent)));
    const dir = sentence((clean(p.affectedDirection) || clean((closed || periods[0] || {}).direction)).toLowerCase());
    const advice = [];
    for (const a of [p.adviceText, p.adviceA, p.otherAdvice, p.adviceB, p.adviceC].map(text)) {
      if (a && !advice.some((b) => b.toLowerCase().includes(a.toLowerCase()))) advice.push(a);
    }
    const speed = realNumber(p.speedLimit);
    const delay = /^-?\d+$/.test(clean(p.expectedDelay))
      ? (realNumber(p.expectedDelay) ? `${realNumber(p.expectedDelay)} min` : '') : clean(p.expectedDelay);
    const lanes = Array.isArray(p.impactedLanes) ? p.impactedLanes.length : 0;
    const cross = [place(p.crossStreet), place(p.secondLocation)].filter(Boolean);
    const from = date(p.start || p.created);
    kind = kind || 'Road report';
    const head = title || (closed ? 'Road closed' : '');
    const credit = clean(p.credit), org = clean(p.orgName);
    return {
      place: place1 || title || kind,
      kind: [kind, clean(p.state)].filter(Boolean).join(', '),
      lead: head || dir,
      updated: short(p.lastUpdated, now),
      facts: [
        ['Speed limit', speed ? `${speed} km/h` : ''],
        ['Delay', delay.replace(/ expected\b/i, '')],
        ['Direction', head ? dir : ''],
        ['Lanes affected', lanes ? String(lanes) : ''],
      ],
      advice: advice.join('\n'),
      where: details,
      diversions: text(p.diversions),
      rows: [
        [cross.length > 1 && clean(p.locationQualifier) === 'between' ? 'Between' : 'Near', cross.join(cross.length > 1 && clean(p.locationQualifier) === 'between' ? ' and ' : ', ')],
        ['Hours', schedule(p.periods)],
        ['Effect', clean(p.impactingNetwork) || clean(p.arrangement)],
        [from && from > now ? 'Starts' : 'Since', when(from, now)],
        ['Until', when(p.end, now)],
        ['By', credit.startsWith(org) ? '' : org],
      ],
      credit,
    };
  }

  // ---------- Beaches ----------

  /** One line on whether a beach is patrolled. `status` is right now and the
   *  hours are today's, so a beach reads both Unpatrolled and patrolled
   *  before the lifeguards start. */
  function patrol(status, patrolledToday, start, end) {
    const s = clean(status).toLowerCase();
    const hours = start && end ? ` ${hour(start)} to ${hour(end)}` : '';
    if (s === 'closed') return 'Closed';
    if (patrolledToday) return `Patrolled today${hours}${s === 'unpatrolled' ? ', not right now' : ''}`;
    if (s === 'unpatrolled') return 'Not patrolled';
    return s ? sentence(s) : '';
  }

  // ---------- Placement ----------

  /**
   * Where a w x h tooltip goes for a pin at (x, y) in a W x H map whose first
   * `top` pixels are under the toolbar: above the pin, else below it, else to
   * the side with more room. Always inside the map. `arrow` is how far along
   * the tooltip's edge the pin is.
   */
  function position({ x, y, w, h, W, H, top = 0, gap = 10, pad = 8 }) {
    const clamp = (v, lo, hi) => Math.max(lo, Math.min(v, Math.max(lo, hi)));
    const min = top + pad;
    const along = clamp(x - w / 2, pad, W - w - pad);
    const arrowX = clamp(x - along, 16, w - 16);
    if (y - gap - h >= min) return { side: 'above', left: along, top: y - gap - h, arrow: arrowX };
    const under = Math.max(y + gap, min);
    if (under + h <= H - pad) return { side: 'below', left: along, top: under, arrow: arrowX };
    const down = clamp(y - h / 2, min, H - h - pad);
    const arrowY = clamp(y - down, 16, h - 16);
    if (W - x >= x && x + gap + w <= W - pad) return { side: 'right', left: x + gap, top: down, arrow: arrowY };
    if (x - gap - w >= pad) return { side: 'left', left: x - gap - w, top: down, arrow: arrowY };
    if (x + gap + w <= W - pad) return { side: 'right', left: x + gap, top: down, arrow: arrowY };
    return { side: 'over', left: along, top: down, arrow: arrowX };
  }

  /**
   * Put Leaflet's tooltips where `position` says. Leaflet only ever opens
   * them on the side it is told to, so tall ones ran off the top of the map.
   * `bars` are the selectors of the controls that float over the map's top.
   */
  function install(L, bars) {
    const proto = L.Tooltip.prototype;
    const SIDES = ['above', 'below', 'left', 'right', 'over'];
    const updateContent = proto._updateContent;
    proto._updateContent = function () {
      updateContent.call(this);
      const el = this._container;
      if (!el) return;
      const tt = el.querySelector('.tt');
      el.classList.toggle('has-tt', !!tt);
      if (!tt) return;
      el.style.setProperty('--h', tt.style.getPropertyValue('--h'));
      // Text the hover styles had to cut: map.html offers it on click.
      this._cut = [...tt.querySelectorAll('.tt-clamp, .tt-rows span:last-child')]
        .some((x) => x.scrollHeight > x.clientHeight + 1);
      tt.classList.toggle('is-cut', this._cut);
      // A picture that fails is hidden, which changes the height.
      tt.querySelectorAll('img').forEach((i) => i.addEventListener('error', () => { if (this._map) this._updatePosition(); }));
    };
    // How far down the bars reach over a tooltip's left and right edges.
    // Measured at most twice a second, as a sticky tooltip moves with the mouse.
    let measured = 0, rects = [];
    function barBottom(map, left, right) {
      const now = Date.now();
      const m = map.getContainer().getBoundingClientRect();
      if (now - measured > 500) {
        measured = now;
        rects = bars.map((s) => document.querySelector(s)).filter(Boolean)
          .map((b) => b.getBoundingClientRect())
          .filter((r) => r.height && r.top - m.top < m.height / 3);
      }
      return rects.filter((r) => r.left - m.left < right && r.right - m.left > left)
        .reduce((b, r) => Math.max(b, r.bottom - m.top), 0);
    }
    proto._setPosition = function (pos) {
      const map = this._map, el = this._container;
      if (!map || !el) return;
      const at = map.layerPointToContainerPoint(pos);
      const size = map.getSize();
      const w = el.offsetWidth, h = el.offsetHeight;
      const anchor = L.point(this._getAnchor());
      const x = at.x + anchor.x, y = at.y + anchor.y;
      const edge = Math.max(8, Math.min(x - w / 2, size.x - w - 8));
      const p = position({
        x, y, w, h, W: size.x, H: size.y,
        top: barBottom(map, edge, edge + w),
        gap: Math.abs(L.point(this.options.offset).y) + (this.options.sticky ? 14 : 10),
      });
      for (const s of SIDES) el.classList.toggle('tt-' + s, s === p.side);
      el.style.setProperty('--at', `${Math.round(p.arrow)}px`);
      L.DomUtil.setPosition(el, map.containerPointToLayerPoint([Math.round(p.left), Math.round(p.top)]));
    };
  }

  window.MapTip = {
    esc, text, clean, place, roads, label, sentence, plural,
    date, when, short, ago, span, hour, direction, region,
    colour, ink, tip, lead, grid, card, rows, note, image,
    schedule, road, patrol, position, install,
  };
})();
