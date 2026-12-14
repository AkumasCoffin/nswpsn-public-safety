/*
 * fire-trail.js — one fire's change timeline, shared by map.html and logs.html.
 *
 * Every fire service on the Fires layer publishes the RFS property names
 * (alertLevel / status / fireType / size), so one reader covers them all.
 *
 * The timeline is built from every stored snapshot, not the newest few. A
 * fire is re-archived whenever its perimeter moves, so a long fire has
 * hundreds of snapshots: St Helens Park had 437 over five days, and the
 * newest 50 (all the panels used to ask for) reached back only twelve
 * hours, so its whole Emergency Warning -> Advice story never showed.
 * ?fields= keeps that affordable: each snapshot comes back as the four
 * keys read here instead of the whole record with its perimeter.
 *
 * Each entry is stamped with the first snapshot that carried the new
 * value, and shows only what became new then; the previous value is the
 * entry below it. The feed's own `updated` stamp is not a change: the RFS
 * re-issues an incident with nothing different often.
 */
(function () {
  'use strict';

  // Display order within one entry: the warning, then where the fire is
  // at, then what kind of fire, then how big.
  const KEYS = [
    ['level', 'alertLevel'],
    ['status', 'status'],
    ['type', 'fireType'],
    ['size', 'size'],
  ];
  const FIELDS = 'alertLevel,status,fireType,size';
  const PAGE = 1000;
  const MAX_PAGES = 5;

  const clean = (v) => (typeof v === 'string' ? v.replace(/\s+/g, ' ').trim() : v == null ? '' : String(v).trim());

  /** When a snapshot was stored, in ms. fetched_at is unix seconds. */
  function stamp(r) {
    const secs = Number(r && r.fetched_at);
    if (Number.isFinite(secs) && secs > 0) return secs > 1e11 ? secs : secs * 1000;
    const t = Date.parse((r && r.fetched_at_iso) || '');
    return Number.isFinite(t) ? t : 0;
  }

  /**
   * Every stored snapshot of one incident, oldest first.
   * `fetchJson(url)` returns the response's `data` envelope; `base` is the
   * API origin. Pages by cursor, up to MAX_PAGES * PAGE snapshots.
   */
  async function load(fetchJson, base, source, sourceId) {
    const all = [];
    let cursor = null;
    for (let page = 0; page < MAX_PAGES; page++) {
      const url = `${base}/api/v1/history?source=${encodeURIComponent(source)}`
        + `&source_id=${encodeURIComponent(sourceId)}&unique=0&full=1&order=desc`
        + `&limit=${PAGE}&fields=${FIELDS}` + (cursor ? `&cursor=${encodeURIComponent(cursor)}` : '');
      const data = await fetchJson(url);
      const recs = (data && data.records) || [];
      all.push(...recs);
      cursor = data && data.next_cursor;
      if (!cursor || !recs.length) break;
    }
    return { snapshots: all.reverse(), truncated: !!cursor };
  }

  /**
   * The timeline, newest first. Each entry: { at, first, level?, status?,
   * type?, size? } holding only the values that became new at `at`.
   * A value that vanishes is the feed dropping a field, not the fire
   * changing, so it is not an entry, and the next value is compared with
   * the last one seen.
   */
  function build(snapshots) {
    const out = [];
    const last = {};
    for (const snap of snapshots || []) {
      const d = snap.data || {};
      const entry = { at: stamp(snap), first: out.length === 0 };
      let moved = false;
      for (const [k, field] of KEYS) {
        const v = clean(d[field]);
        if (!v || v === last[k]) continue;
        last[k] = v;
        entry[k] = v;
        moved = true;
      }
      if (moved) out.push(entry);
    }
    return out.reverse();
  }

  function fmtTime(ms) {
    if (!ms) return '';
    return new Date(ms).toLocaleString('en-AU', {
      day: 'numeric', month: 'short', hour: 'numeric', minute: '2-digit',
    }).replace(',', '');
  }

  const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  function colours(entry, sourceType) {
    const FV = window.FireVocab;
    const level = entry.level && FV && FV.isLevel(entry.level) ? FV.levelColor(entry.level) : null;
    let status = null;
    if (entry.status && FV) {
      const e = FV.statusEntry(entry.status, entry.type || sourceType);
      if (e && e.id !== 'unknown') status = e.ring;
    }
    return { level, status };
  }

  let styled = false;
  function injectStyle() {
    if (styled || typeof document === 'undefined') return;
    styled = true;
    const css = `
.ftl{list-style:none;margin:0;padding:0 0 0 .55rem;border-left:2px solid rgba(148,163,184,.18)}
.ftl-e{position:relative;padding:.1rem 0 .55rem .75rem;min-width:0}
.ftl-e::before{content:'';position:absolute;left:-.98rem;top:.36rem;width:.55rem;height:.55rem;border-radius:50%;background:#0f172a;border:2px solid var(--c,#64748b)}
.ftl-e.now::before{background:color-mix(in srgb,var(--c,#64748b) 40%,#0f172a)}
.ftl-top{display:flex;align-items:baseline;gap:.5rem;flex-wrap:wrap}
.ftl-time{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:.68rem;color:#94a3b8;white-space:nowrap}
.ftl-bits{display:flex;flex-wrap:wrap;align-items:baseline;gap:.15rem .45rem;min-width:0;font-size:.78rem}
.ftl-v{font-weight:600;color:#e2e8f0}
.ftl-dim{color:#cbd5e1}
.ftl-sep{color:#475569}
.ftl-more{font-size:.66rem;color:#64748b;margin:-.1rem 0 .4rem .2rem}
.ftl.small .ftl-bits{font-size:.7rem}.ftl.small .ftl-time{font-size:.62rem}`;
    const el = document.createElement('style');
    el.id = 'fire-trail-style';
    el.textContent = css;
    document.head.appendChild(el);
  }

  /**
   * The timeline as HTML: '' when the fire has not changed since it was
   * first seen. opts: { limit, small, sourceType, moreHtml }.
   */
  function render(entries, opts) {
    const o = opts || {};
    if (!entries || entries.length < 2) return '';
    injectStyle();
    const shown = o.limit ? entries.slice(0, o.limit) : entries;
    const rows = shown.map((e, i) => {
      const c = colours(e, o.sourceType);
      const bits = [];
      if (e.level) bits.push(`<span class="ftl-v" style="color:${c.level || '#e2e8f0'}">${esc(e.level)}</span>`);
      if (e.status) bits.push(`<span class="ftl-v" style="color:${c.status || '#e2e8f0'}">${esc(e.status)}</span>`);
      if (e.type) bits.push(`<span class="ftl-dim">${esc(e.type)}</span>`);
      if (e.size) bits.push(`<span class="ftl-dim">${esc(e.size)}</span>`);
      // The dot takes the colour of the biggest thing that moved.
      const dot = c.level || c.status || '#64748b';
      return `<li class="ftl-e${i === 0 ? ' now' : ''}" style="--c:${dot}">`
        + `<div class="ftl-top"><span class="ftl-time">${esc(fmtTime(e.at))}</span>`
        + `<div class="ftl-bits">${bits.join('<span class="ftl-sep">·</span>')}</div></div></li>`;
    }).join('');
    const hidden = entries.length - shown.length;
    const more = hidden > 0 ? `<div class="ftl-more">+${hidden} earlier${o.moreHtml ? ' · ' + o.moreHtml : ''}</div>` : '';
    return `<ul class="ftl${o.small ? ' small' : ''}">${rows}</ul>${more}`;
  }

  window.FireTrail = { FIELDS, load, build, render, fmtTime };
})();
