"""
Pager message filters for alert presets.

A preset with the pager switched on can narrow which pager messages it posts
by three things:

  capcode       preset.pager_capcodes   comma-separated text (legacy column)
  incident type preset.filters.pager.types     e.g. ["MVA", "Bush Fire"]
  agency        preset.filters.pager.agencies  e.g. ["NSWRFS", "SES"]

Within one filter a message needs to hit any of the listed values (only a
handful of capcodes are paged for one job). Across filters every one that is
set must match: capcodes {A, B} with types {MVA} posts an MVA paged to A or
B. A preset with none set gets every pager message, as before. (A `match` key
written by the short-lived All/Any toggle is ignored.)

Incident type is the backend's parsed `type` (sources/pager.ts parsePagerType,
the same value the map and logs show). Agency is the backend's `agency`:
Pagermon's capcode alias tag, normalised to NSWRFS / FRNSW / NSWAS / SES /
POLICE / VRA, or inferred from the message when Pagermon has none. Stop
messages have the type "STOP MESSAGE" (alert_poller._format_api_pager), so a
type filter drops them unless that type is picked.

The Node validator (backends/node/src/services/dashboardFilterValidator.ts)
stores the same shape; keep the two in step.
"""
from __future__ import annotations

import re
from typing import Any

MAX_ENTRIES = 50


def normalise_type(value: Any) -> str:
    """Compare key for an incident type: case- and spacing-insensitive."""
    return re.sub(r'\s+', ' ', str(value or '')).strip().upper()


def normalise_agency(value: Any) -> str:
    """Canonical NSW service code, mirroring normaliseAgency in
    backends/node/src/sources/pager.ts so "RFS" or "Rural Fire Service"
    typed into /pager matches the NSWRFS the backend sends."""
    s = str(value or '').strip()
    if not s:
        return ''
    u = s.upper()
    if re.search(r'RFS|RURAL FIRE', u):
        return 'NSWRFS'
    if re.search(r'FRNSW|FIRE\s*(?:&|AND)?\s*RESCUE|^FIRE$', u):
        return 'FRNSW'
    if re.search(r'AMBUL|NSWAS|PARAMED', u):
        return 'NSWAS'
    if re.search(r'\bSES\b|STATE EMERGENCY', u):
        return 'SES'
    if re.search(r'POLICE|NSWPF', u):
        return 'POLICE'
    if re.search(r'\bVRA\b|VOLUNTEER RESCUE', u):
        return 'VRA'
    return u


def normalise_capcode(value: Any) -> str:
    """Compare key for a capcode: upper-cased, leading zeros stripped, the
    same normalisation the backend's capcode table uses (normalizeCapcode in
    backends/node/src/api/node-data.ts), so a capcode picked from that list
    matches a message whose address carries the zeros."""
    s = str(value or '').strip().upper()
    stripped = s.lstrip('0')
    return stripped if stripped else ('0' if s else '')


def parse_capcodes(raw: Any) -> list[str]:
    """pager_capcodes as an upper-cased list (it is stored as text)."""
    if isinstance(raw, list):
        items = [str(c) for c in raw]
    elif raw:
        items = str(raw).split(',')
    else:
        items = []
    return [c.strip().upper() for c in items if c.strip()]


def split_list(raw: str | None) -> list[str]:
    """Comma-separated slash-command input as a de-duplicated list."""
    out: list[str] = []
    for part in str(raw or '').split(','):
        p = re.sub(r'\s+', ' ', part).strip()
        if p and p not in out:
            out.append(p)
    return out


def get_pager_filters(preset: dict[str, Any]) -> dict[str, Any]:
    """The preset's pager filter block, normalised: {types, agencies}."""
    f = preset.get('filters') if isinstance(preset, dict) else None
    pf = f.get('pager') if isinstance(f, dict) else None
    if not isinstance(pf, dict):
        pf = {}
    types = [str(t) for t in (pf.get('types') or []) if normalise_type(t)]
    agencies = [normalise_agency(a) for a in (pf.get('agencies') or []) if normalise_agency(a)]
    return {'types': types, 'agencies': list(dict.fromkeys(agencies))}


def build_pager_filters(types: list[str], agencies: list[str]) -> dict[str, Any]:
    """The filters.pager block to store, or {} when nothing is set."""
    types = [t for t in types if normalise_type(t)][:MAX_ENTRIES]
    agencies = list(dict.fromkeys(normalise_agency(a) for a in agencies if normalise_agency(a)))[:MAX_ENTRIES]
    out: dict[str, Any] = {}
    if types:
        out['types'] = types
    if agencies:
        out['agencies'] = agencies
    return out


def pager_message_matches(preset: dict[str, Any], msg: dict[str, Any]) -> bool:
    """True when a pager message passes the preset's capcode / type / agency
    filters. No filters set means every message passes."""
    conditions: list[bool] = []

    capcodes = parse_capcodes(preset.get('pager_capcodes'))
    if capcodes:
        wanted_caps = {normalise_capcode(c) for c in capcodes}
        conditions.append(normalise_capcode(msg.get('capcode')) in wanted_caps)

    pf = get_pager_filters(preset)
    if pf['types']:
        wanted = {normalise_type(t) for t in pf['types']}
        conditions.append(normalise_type(msg.get('type')) in wanted)
    if pf['agencies']:
        conditions.append(normalise_agency(msg.get('agency')) in set(pf['agencies']))

    return all(conditions)


def describe_pager_filters(preset: dict[str, Any], limit: int = 6) -> str:
    """One line for /setup, /alert-list and friends: "all messages" or e.g.
    "capcodes: `A`, `B` · types: MVA · agencies: SES"."""
    def _list(items: list[str], code: bool) -> str:
        shown = ', '.join((f'`{i}`' if code else i) for i in items[:limit])
        if len(items) > limit:
            shown += f' _+{len(items) - limit} more_'
        return shown

    capcodes = parse_capcodes(preset.get('pager_capcodes'))
    pf = get_pager_filters(preset)
    parts = []
    if capcodes:
        parts.append(f"capcodes: {_list(capcodes, True)}")
    if pf['types']:
        parts.append(f"types: {_list(pf['types'], False)}")
    if pf['agencies']:
        parts.append(f"agencies: {_list(pf['agencies'], False)}")
    if not parts:
        return 'all messages'
    return ' · '.join(parts)
