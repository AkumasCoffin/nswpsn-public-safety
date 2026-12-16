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
 * It is two timelines: status/warning/type, and size, because size moves
 * far more often and in one list buried every warning change.
 * Each entry is stamped with the first snapshot that carried the new
 * value, and shows only what became new then; the previous value is the
 * entry below it. The feed's own `updated` stamp is not a change: the RFS
 * re-issues an incident with nothing different often.
 */
(function () {
  'use strict';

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

  // Two timelines, read apart: what the fire is (warning, status, type)
  // and how big it is. Size moves far more often, and in one list it
  // pushed every warning change out of view.
  const GROUPS = {
    state: [['level', 'alertLevel'], ['status', 'status'], ['type', 'fireType']],
    size: [['size', 'size']],
  };

  function walk(snapshots, keys) {
    const out = [];
    const last = {};
    for (const snap of snapshots || []) {
      const d = snap.data || {};
      const entry = { at: stamp(snap), first: out.length === 0 };
      let moved = false;
      for (const [k, field] of keys) {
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

  /**
   * The two timelines, each newest first: { state, size }. Each entry
   * holds only the values that became new at `at` (the first, everything
   * the fire started with). A value that vanishes is the feed dropping a
   * field, not the fire changing, so it is not an entry.
   */
  function build(snapshots) {
    return { state: walk(snapshots, GROUPS.state), size: walk(snapshots, GROUPS.size) };
  }

  /** How many entries there are past the first sighting, in both timelines. */
  function count(trail) {
    if (!trail) return 0;
    return Math.max(0, (trail.state || []).length - 1) + Math.max(0, (trail.size || []).length - 1);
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
.ftl-h{font-size:.6rem;font-weight:700;text-transform:uppercase;letter-spacing:.08em;color:#64748b;margin:.35rem 0 .35rem}
.ftl + .ftl-h,.ftl-more + .ftl-h{margin-top:.6rem}
.ftl.small .ftl-bits{font-size:.7rem}.ftl.small .ftl-time{font-size:.62rem}`;
    const el = document.createElement('style');
    el.id = 'fire-trail-style';
    el.textContent = css;
    document.head.appendChild(el);
  }

  function list(entries, o, cls) {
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
    const more = hidden > 0 ? `<div class="ftl-more">+${hidden} earlier</div>` : '';
    return `<ul class="ftl${o.small ? ' small' : ''}">${rows}</ul>${more}`;
  }

  /**
   * Both timelines as HTML, each under its own heading and only when it
   * has moved since the fire was first seen; '' when neither has.
   * opts: { stateLimit, sizeLimit, small, sourceType }.
   */
  function render(trail, opts) {
    const o = opts || {};
    if (!trail) return '';
    injectStyle();
    const parts = [];
    if (trail.state && trail.state.length > 1) {
      parts.push(`<div class="ftl-h">Status &amp; warning</div>` + list(trail.state, { ...o, limit: o.stateLimit }));
    }
    if (trail.size && trail.size.length > 1) {
      parts.push(`<div class="ftl-h">Size</div>` + list(trail.size, { ...o, limit: o.sizeLimit }));
    }
    return parts.join('');
  }

  window.FireTrail = { FIELDS, load, build, count, render, fmtTime };
})();
