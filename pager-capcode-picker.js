/*
 * Pager capcode picker, shared by the dashboard's pager preset editor and the
 * /logs filter bar. Lists every capcode Pagermon knows (alias + agency):
 * search by capcode or name, agency tabs, "select all shown", click-and-drag
 * (or shift-click) to select a run of rows, a "selected only" view, and a box
 * for capcodes the list doesn't have.
 *
 *   const picker = PagerCapcodePicker.create({
 *     selected: ['1234567'],          // initial picks (any zero padding)
 *     loadRows: () => Promise<[{capcode, alias, agency}] | null>,
 *     onChange: (codes) => {},        // after each finished change
 *     view: { q, agency, selectedOnly, scroll },  // optional, kept across rebuilds
 *     countText: (n) => '...',        // optional summary line
 *   });
 *   container.appendChild(picker.el);
 *   picker.getSelected(); picker.setSelected([...]);
 *
 * Capcodes are compared without leading zeros, the same key the backend's
 * history filter and the Discord bot use. Agencies arrive as codes
 * (NSWRFS, FRNSW, SES, VRA, NSWAS, POLICE) and are colour coded:
 * FRNSW red, RFS orange, VRA green, SES yellow.
 */
(function () {
  'use strict';

  const AGENCY_LABELS = {
    NSWRFS: 'RFS', FRNSW: 'FRNSW', NSWAS: 'Ambulance', SES: 'SES', POLICE: 'Police', VRA: 'VRA',
  };
  const AGENCY_COLORS = {
    FRNSW: '#ef4444', NSWRFS: '#f97316', VRA: '#22c55e', SES: '#eab308',
  };
  const NEUTRAL = '#94a3b8';

  function normCapcode(v) {
    const s = String(v == null ? '' : v).trim().toUpperCase();
    const t = s.replace(/^0+/, '');
    return t || (s ? '0' : '');
  }
  function agencyLabel(a) { return a ? (AGENCY_LABELS[a] || a) : 'No agency'; }
  function agencyColor(a) { return (a && AGENCY_COLORS[a]) || NEUTRAL; }

  const CSS = `
.pcp { display: flex; flex-direction: column; gap: 0.4rem; font-size: 0.8rem; }
.pcp-bar { display: flex; align-items: center; gap: 0.4rem; flex-wrap: wrap; }
.pcp-spacer { flex: 1; }
.pcp-input {
  flex: 1; min-width: 160px; font: inherit; padding: 0.35rem 0.55rem; border-radius: 6px;
  color: var(--text-main, var(--text-primary, #e2e8f0));
  background: var(--surface-inset, var(--lg-well, rgba(15,23,42,0.6)));
  border: 1px solid var(--border-subtle, var(--lg-border, rgba(148,163,184,0.25)));
}
.pcp-input:focus { outline: none; border-color: var(--accent, #f97316); }
.pcp-btn, .pcp-tab {
  font: inherit; cursor: pointer; border-radius: 999px; padding: 0.2rem 0.6rem;
  color: var(--text-muted, var(--text-secondary, #cbd5e1)); background: transparent;
  border: 1px solid var(--border-subtle, var(--lg-border, rgba(148,163,184,0.25)));
  display: inline-flex; align-items: center; gap: 0.35rem; white-space: nowrap;
}
.pcp-btn:hover, .pcp-tab:hover { color: var(--text-main, #f1f5f9); border-color: var(--border-strong, var(--lg-border-strong, rgba(148,163,184,0.45))); }
.pcp-btn.on { color: var(--text-main, #f1f5f9); border-color: var(--accent, #f97316); background: rgba(249,115,22,0.14); }
.pcp-tabs { display: flex; flex-wrap: wrap; gap: 0.3rem; }
.pcp-tab .pcp-dot { width: 0.55rem; height: 0.55rem; border-radius: 50%; background: var(--pcp-c); }
.pcp-tab .pcp-n { font-family: var(--font-mono, ui-monospace, monospace); opacity: 0.7; }
.pcp-tab.on { color: var(--text-main, #f1f5f9); border-color: var(--pcp-c); background: color-mix(in srgb, var(--pcp-c) 18%, transparent); }
.pcp-count { color: var(--text-soft, var(--text-muted, #94a3b8)); }
.pcp-list {
  max-height: 320px; overflow-y: auto; user-select: none; -webkit-user-select: none;
  border: 1px solid var(--border-subtle, var(--lg-border, rgba(148,163,184,0.25)));
  border-radius: var(--radius-sm, 8px);
  background: var(--surface-inset, var(--lg-well, rgba(15,23,42,0.6)));
}
.pcp-empty { padding: 0.6rem 0.7rem; color: var(--text-soft, #94a3b8); }
.pcp-row {
  display: grid; grid-template-columns: 1.1rem 7rem 1fr auto; align-items: center; gap: 0.55rem;
  padding: 0.3rem 0.6rem; cursor: pointer; color: var(--text-muted, #cbd5e1);
  border-bottom: 1px solid var(--border-subtle, var(--lg-border, rgba(148,163,184,0.15)));
  border-left: 3px solid var(--pcp-c);
}
.pcp-row:last-child { border-bottom: 0; }
.pcp-row:hover { background: rgba(148,163,184,0.08); color: var(--text-main, #f1f5f9); }
.pcp-row.on { background: color-mix(in srgb, var(--pcp-c) 14%, transparent); color: var(--text-main, #f1f5f9); }
.pcp-box {
  width: 0.9rem; height: 0.9rem; border-radius: 3px;
  border: 1px solid var(--border-strong, var(--lg-border-strong, rgba(148,163,184,0.45)));
}
.pcp-row.on .pcp-box { background: var(--pcp-c); border-color: var(--pcp-c); }
.pcp-code { font-family: var(--font-mono, ui-monospace, monospace); }
.pcp-alias { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.pcp-agency { color: var(--pcp-c); font-weight: 600; }
@media (max-width: 600px) {
  .pcp-row { grid-template-columns: 1.1rem 5.5rem 1fr; }
  .pcp-agency { display: none; }
}
`;
  function injectStyles() {
    if (document.getElementById('pcp-styles')) return;
    const st = document.createElement('style');
    st.id = 'pcp-styles';
    st.textContent = CSS;
    document.head.appendChild(st);
  }

  function h(tag, attrs, kids) {
    const n = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v == null) continue;
      if (k === 'class') n.className = v;
      else if (k === 'style') n.style.cssText = v;
      else n.setAttribute(k, v);
    }
    for (const c of [].concat(kids == null ? [] : kids)) {
      if (c == null) continue;
      n.appendChild(typeof c === 'string' ? document.createTextNode(c) : c);
    }
    return n;
  }

  function create(opts) {
    injectStyles();
    const o = opts || {};
    const view = o.view || { q: '', agency: '', selectedOnly: false, scroll: 0 };
    const selected = new Set((o.selected || []).map(normCapcode).filter(Boolean));
    const onChange = typeof o.onChange === 'function' ? o.onChange : () => {};
    const countText = typeof o.countText === 'function'
      ? o.countText
      : (n) => (n ? `${n} selected` : 'None selected: any capcode');
    const changed = () => onChange(Array.from(selected));
    const stop = (e) => e.stopPropagation();

    const search = h('input', {
      type: 'search', class: 'pcp-input', placeholder: 'Search capcode or name', 'aria-label': 'Search capcodes',
    });
    search.value = view.q || '';
    const onlyBtn = h('button', { type: 'button', class: 'pcp-btn' + (view.selectedOnly ? ' on' : '') }, 'Selected only');
    const tabs = h('div', { class: 'pcp-tabs' });
    const countEl = h('span', { class: 'pcp-count' });
    const selAllBtn = h('button', { type: 'button', class: 'pcp-btn' }, 'Select all shown');
    const clearShownBtn = h('button', { type: 'button', class: 'pcp-btn' }, 'Clear shown');
    const clearAllBtn = h('button', { type: 'button', class: 'pcp-btn' }, 'Clear all');
    const list = h('div', { class: 'pcp-list', role: 'listbox', 'aria-multiselectable': 'true' },
      h('div', { class: 'pcp-empty' }, 'Loading capcodes…'));
    const addInput = h('input', {
      type: 'text', class: 'pcp-input', placeholder: 'Add capcodes not in the list, comma-separated',
    });
    const addBtn = h('button', { type: 'button', class: 'pcp-btn' }, 'Add');

    let all = [];       // [{capcode, alias, agency}]
    let shown = [];     // rows drawn, in order
    let lastIdx = null; // shift-click anchor
    let loaded = false;

    const refreshCount = () => { countEl.textContent = countText(selected.size); };

    const rowsFor = () => {
      const q = (view.q || '').trim().toUpperCase();
      const qn = normCapcode(q);
      // Picks the list doesn't know still show, so they can be cleared.
      const known = new Set(all.map(r => r.capcode));
      const extra = Array.from(selected).filter(c => !known.has(c))
        .map(c => ({ capcode: c, alias: '', agency: null, unknown: true }));
      return extra.concat(all).filter(r => {
        if (view.selectedOnly && !selected.has(r.capcode)) return false;
        if (view.agency && (r.agency || '-') !== view.agency) return false;
        if (q && !(r.capcode.includes(qn) || r.alias.toUpperCase().includes(q))) return false;
        return true;
      });
    };

    const paintRow = (row, on) => {
      row.classList.toggle('on', on);
      row.setAttribute('aria-selected', on ? 'true' : 'false');
    };

    const drawTabs = () => {
      tabs.innerHTML = '';
      const counts = new Map();
      for (const r of all) counts.set(r.agency || '-', (counts.get(r.agency || '-') || 0) + 1);
      const mk = (key, label, n, color) => {
        const b = h('button', {
          type: 'button', class: 'pcp-tab' + (view.agency === key ? ' on' : ''), style: `--pcp-c:${color}`,
        }, [key ? h('span', { class: 'pcp-dot' }) : null, label, h('span', { class: 'pcp-n' }, String(n))]);
        b.addEventListener('click', (e) => { e.stopPropagation(); view.agency = key; drawTabs(); drawList(); });
        return b;
      };
      tabs.appendChild(mk('', 'All', all.length, 'var(--accent, #f97316)'));
      for (const [k, n] of Array.from(counts.entries()).sort((a, b) => b[1] - a[1])) {
        tabs.appendChild(mk(k, k === '-' ? 'No agency' : agencyLabel(k), n, agencyColor(k === '-' ? null : k)));
      }
    };

    const drawList = () => {
      shown = rowsFor();
      lastIdx = null;
      list.innerHTML = '';
      selAllBtn.textContent = `Select all shown (${shown.length})`;
      if (!shown.length) {
        list.appendChild(h('div', { class: 'pcp-empty' },
          !loaded ? 'Loading capcodes…' : (all.length || selected.size ? 'No capcode matches.' : 'No capcodes known yet.')));
        return;
      }
      const frag = document.createDocumentFragment();
      shown.forEach((r, i) => {
        const row = h('div', {
          class: 'pcp-row', role: 'option', 'data-i': String(i), style: `--pcp-c:${agencyColor(r.agency)}`,
          title: r.unknown ? 'Not in the Pagermon capcode list' : `${r.capcode} ${r.alias}`,
        }, [
          h('span', { class: 'pcp-box', 'aria-hidden': 'true' }),
          h('span', { class: 'pcp-code' }, r.capcode),
          h('span', { class: 'pcp-alias' }, r.unknown ? 'Not in the Pagermon list' : (r.alias || '')),
          h('span', { class: 'pcp-agency' }, r.unknown ? '' : agencyLabel(r.agency)),
        ]);
        paintRow(row, selected.has(r.capcode));
        frag.appendChild(row);
      });
      list.appendChild(frag);
    };

    const setRow = (i, on) => {
      const r = shown[i];
      if (!r) return;
      if (on) selected.add(r.capcode); else selected.delete(r.capcode);
      const row = list.querySelector(`.pcp-row[data-i="${i}"]`);
      if (row) paintRow(row, on);
    };
    const rowIndexAt = (target) => {
      const row = target && target.closest ? target.closest('.pcp-row') : null;
      return row && list.contains(row) ? Number(row.getAttribute('data-i')) : null;
    };

    // Drag select (mouse) / tap toggle (touch, pen). Rows between two
    // pointer samples are filled in, so a fast drag doesn't skip any.
    let drag = null; // { mode, last }
    const endDrag = () => {
      if (!drag) return;
      drag = null;
      changed();
    };
    list.addEventListener('pointerdown', (e) => {
      e.stopPropagation();
      const i = rowIndexAt(e.target);
      if (i === null || e.button !== 0) return;
      if (e.shiftKey && lastIdx !== null) {
        e.preventDefault();
        const on = !selected.has(shown[i].capcode) || selected.has(shown[lastIdx].capcode);
        const [a, b] = i < lastIdx ? [i, lastIdx] : [lastIdx, i];
        for (let k = a; k <= b; k++) setRow(k, on);
        lastIdx = i; refreshCount(); changed();
        return;
      }
      const mode = !selected.has(shown[i].capcode);
      setRow(i, mode);
      lastIdx = i;
      refreshCount();
      if (e.pointerType === 'mouse') {
        e.preventDefault(); // no text selection while dragging
        drag = { mode, last: i };
        document.addEventListener('pointerup', endDrag, { once: true });
      } else {
        changed();
      }
    });
    list.addEventListener('pointermove', (e) => {
      if (!drag) return;
      const i = rowIndexAt(document.elementFromPoint(e.clientX, e.clientY));
      if (i === null || i === drag.last) return;
      const [a, b] = i < drag.last ? [i, drag.last] : [drag.last, i];
      for (let k = a; k <= b; k++) setRow(k, drag.mode);
      drag.last = i; lastIdx = i;
      refreshCount();
    });
    list.addEventListener('scroll', () => { view.scroll = list.scrollTop; });

    search.addEventListener('input', () => { view.q = search.value; drawList(); });
    search.addEventListener('keydown', (e) => { if (e.key === 'Enter') e.preventDefault(); });
    onlyBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      view.selectedOnly = !view.selectedOnly;
      onlyBtn.classList.toggle('on', view.selectedOnly);
      drawList();
    });
    selAllBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      for (const r of shown) selected.add(r.capcode);
      drawList(); refreshCount(); changed();
    });
    clearShownBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      for (const r of shown) selected.delete(r.capcode);
      drawList(); refreshCount(); changed();
    });
    clearAllBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      if (!selected.size) return;
      selected.clear();
      drawList(); refreshCount(); changed();
    });
    const addTyped = () => {
      const codes = addInput.value.split(',').map(normCapcode).filter(Boolean);
      if (!codes.length) return;
      for (const c of codes) selected.add(c);
      addInput.value = '';
      drawList(); refreshCount(); changed();
    };
    addBtn.addEventListener('click', (e) => { e.stopPropagation(); addTyped(); });
    addInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); addTyped(); } });

    const setRows = (rows) => {
      loaded = true;
      if (rows === null) {
        all = [];
        list.innerHTML = '';
        list.appendChild(h('div', { class: 'pcp-empty' },
          'Could not load the capcode list. Capcodes already picked are kept; reload to try again.'));
      } else {
        all = (rows || []).map(r => ({
          capcode: normCapcode(r.capcode),
          alias: String(r.alias || ''),
          agency: r.agency || null,
        })).filter(r => r.capcode);
      }
      if (view.agency && !all.some(r => (r.agency || '-') === view.agency)) view.agency = '';
      drawTabs();
      if (rows !== null) drawList();
      list.scrollTop = view.scroll || 0;
    };
    if (typeof o.loadRows === 'function') {
      Promise.resolve(o.loadRows()).then(setRows, () => setRows(null));
    }

    refreshCount();
    const root = h('div', { class: 'pcp' }, [
      o.intro ? h('div', { class: 'pcp-count' }, o.intro) : null,
      h('div', { class: 'pcp-bar' }, [search, onlyBtn]),
      tabs,
      h('div', { class: 'pcp-bar' }, [countEl, h('span', { class: 'pcp-spacer' }), selAllBtn, clearShownBtn, clearAllBtn]),
      list,
      h('div', { class: 'pcp-bar' }, [addInput, addBtn]),
    ]);
    root.addEventListener('click', stop);

    return {
      el: root,
      getSelected: () => Array.from(selected),
      setSelected(codes) {
        selected.clear();
        for (const c of (codes || []).map(normCapcode).filter(Boolean)) selected.add(c);
        refreshCount();
        drawList();
      },
      setRows,
      focus: () => search.focus(),
    };
  }

  window.PagerCapcodePicker = {
    create, normCapcode, agencyLabel, agencyColor, AGENCY_LABELS, AGENCY_COLORS,
  };
})();
