# -*- coding: utf-8 -*-
"""The alert-type catalog — loaded from shared/alert-catalog.json at runtime.

This is the same file the backend reads (backends/node/src/services/
alertCatalog.ts) and the same one the dashboard renders from, via
GET /api/dashboard/alert-catalog. One definition, three consumers.

It used to be nine hand-maintained copies across three languages — ALERT_TYPES
in bot.py, three maps in embeds.py, three ladders in alert_poller.py, the
backend whitelist, the dashboard's PROVIDERS literal and the README table —
with nothing checking them against each other. That is how Victoria's SES, EMV
and ESTA records came to be ingested but unalertable, and how the backend came
to reject keys the dashboard was offering.
"""

import json
import os
from typing import Any, Dict, List, Optional

_CATALOG_RELATIVE = os.path.join('shared', 'alert-catalog.json')


def _locate() -> str:
    """Walk up from this file looking for shared/alert-catalog.json."""
    override = os.environ.get('ALERT_CATALOG_PATH')
    if override:
        return os.path.abspath(override)

    here = os.path.dirname(os.path.abspath(__file__))
    for _ in range(8):
        candidate = os.path.join(here, _CATALOG_RELATIVE)
        if os.path.isfile(candidate):
            return candidate
        parent = os.path.dirname(here)
        if parent == here:
            break
        here = parent
    raise FileNotFoundError(
        'alert-catalog.json not found (looked for %s above %s). '
        'Set ALERT_CATALOG_PATH to override.'
        % (_CATALOG_RELATIVE, os.path.dirname(os.path.abspath(__file__)))
    )


def _load() -> Dict[str, Any]:
    with open(_locate(), encoding='utf-8') as fh:
        cat = json.load(fh)

    providers = {p['key'] for p in cat['providers']}
    seen = set()
    for t in cat['types']:
        if t['key'] in seen:
            raise ValueError('duplicate alert type key: %s' % t['key'])
        seen.add(t['key'])
        if t['provider'] not in providers:
            raise ValueError(
                'alert type %s names unknown provider %s' % (t['key'], t['provider']))
        if t.get('state') is not None and t['state'] not in STATE_CODES:
            raise ValueError(
                'alert type %s names unknown state %s' % (t['key'], t['state']))
    return cat


# The states a preset's States filter can name (filters.states), as the
# dashboard stores them. Same list and order as the backend's AU_STATES.
STATE_CODES = ('NSW', 'VIC', 'QLD', 'SA', 'WA', 'TAS', 'NT', 'ACT')

# Full names, for records that write their state out (shark reports carry the
# feed's own text).
_STATE_NAMES = {
    'new south wales': 'NSW', 'victoria': 'VIC', 'queensland': 'QLD',
    'south australia': 'SA', 'western australia': 'WA', 'tasmania': 'TAS',
    'northern territory': 'NT', 'australian capital territory': 'ACT',
}


CATALOG: Dict[str, Any] = _load()

PROVIDERS: List[Dict[str, Any]] = CATALOG['providers']
TYPE_DEFS: List[Dict[str, Any]] = CATALOG['types']
SEVERITY_SCALES: Dict[str, Dict[str, Any]] = CATALOG['severityScales']

BY_KEY: Dict[str, Dict[str, Any]] = {t['key']: t for t in TYPE_DEFS}
PROVIDER_BY_KEY: Dict[str, Dict[str, Any]] = {p['key']: p for p in PROVIDERS}

# Retired key -> canonical key. Presets saved before a rename keep working.
ALIASES: Dict[str, str] = {
    a: t['key'] for t in TYPE_DEFS for a in t.get('aliases', [])
}

# key -> standalone label, the bot's ALERT_TYPES replacement.
LABELS: Dict[str, str] = {t['key']: t['botLabel'] for t in TYPE_DEFS}

# key -> endpoint, for every type that is polled generically. Types with a
# bespoke checker (user_incident, radio_summary) have endpoint null and are
# deliberately absent.
ENDPOINTS: Dict[str, str] = {
    t['key']: t['endpoint'] for t in TYPE_DEFS if t.get('endpoint')
}


# feedShape -> set of keys. The poller's id and timestamp ladders branch on the
# SHAPE a record arrives in, not on the key; deriving the key sets from the
# catalog is what stops a newly added agency silently missing a branch.
SHAPES: Dict[str, set] = {}
for _t in TYPE_DEFS:
    SHAPES.setdefault(_t['feedShape'], set()).add(_t['key'])


def shape(key: str) -> Optional[str]:
    t = type_def(key)
    return t['feedShape'] if t else None


def keys_with_shape(*names: str) -> set:
    """Every alert type whose records arrive in one of these shapes."""
    out = set()
    for n in names:
        out |= SHAPES.get(n, set())
    return out


def canonical(key: str) -> Optional[str]:
    """Fold a possibly-retired key to its canonical form, or None if unknown."""
    if key in BY_KEY:
        return key
    return ALIASES.get(key)


def severity_scale_for(key: str) -> Optional[Dict[str, Any]]:
    """The severity scale a type uses, or None if it has no severity."""
    t = type_def(key)
    if not t or not t.get('severityScale'):
        return None
    return SEVERITY_SCALES.get(t['severityScale'])


def severity_tokens(key: str) -> List[str]:
    """Ordered floor tokens for a type, worst last. Empty if it has none."""
    scale = severity_scale_for(key)
    return [o['value'] for o in scale['options']] if scale else []


def severity_token(key: str, item: Any) -> Optional[str]:
    """Read a record's severity and map it onto its type's scale.

    Returns None when the record carries no usable severity — callers treat
    that as "no severity available" and let the floor pass rather than
    dropping an alert over missing upstream metadata.
    """
    scale = severity_scale_for(key)
    if not scale or not isinstance(item, dict):
        return None
    raw = _get_field(item, scale['field'])
    if raw is None:
        return None
    return scale['map'].get(str(raw).strip().lower())


def accepted_keys(key: str) -> List[str]:
    """Every spelling a stored preset might use for this type.

    A preset saved before a rename still holds the old string, and the row is
    only rewritten when migrate_canonical_alert_types.py runs. Matching on the
    canonical key alone would silently drop those subscribers in the meantime.
    """
    canon = canonical(key)
    if not canon:
        return [key]
    t = BY_KEY[canon]
    return [canon] + list(t.get('aliases', []))


def type_def(key: str) -> Optional[Dict[str, Any]]:
    canon = canonical(key)
    return BY_KEY.get(canon) if canon else None


def label(key: str) -> str:
    t = type_def(key)
    return t['botLabel'] if t else key


def color(key: str) -> Optional[int]:
    """Embed accent as an int, parsed from the catalog's hex string."""
    t = type_def(key)
    if not t or not t.get('color'):
        return None
    return int(str(t['color']).lstrip('#'), 16)


def icon(key: str) -> str:
    t = type_def(key)
    return t.get('icon', '') if t else ''


def home_state(key: str) -> Optional[str]:
    """The one state every record of this type is in, or None for a type whose
    records span states (BOM warnings, FIRMS, shark reports, pager, The Wire)."""
    t = type_def(key)
    return t.get('state') if t else None


def state_code(value: Any) -> Optional[str]:
    """A state as a code (NSW, VIC, …) from a code or a full name, else None."""
    s = str(value or '').strip()
    if not s:
        return None
    if s.upper() in STATE_CODES:
        return s.upper()
    return _STATE_NAMES.get(s.lower())


def alert_state(key: str, item: Any) -> Optional[str]:
    """Which state an alert is in, or None when that cannot be known.

    The record's own `state` first — properties.state on a GeoJSON feature
    (every road record carries one, Live Traffic NSW's included), a top-level
    state on a flat record — then the type's home state from the catalog.
    """
    if isinstance(item, dict):
        props = item.get('properties')
        if isinstance(props, dict):
            code = state_code(props.get('state'))
            if code:
                return code
        code = state_code(item.get('state'))
        if code:
            return code
    return home_state(key)


def alert_states(key: str, item: Any) -> List[str]:
    """Every state an alert is in, empty when that cannot be known.

    A BOM warning can be for NSW and the ACT at once and lists both in
    `states`; anything else is in the one state alert_state finds.
    """
    if isinstance(item, dict) and isinstance(item.get('states'), (list, tuple)):
        codes = [c for c in map(state_code, item['states']) if c]
        if codes:
            return codes
    st = alert_state(key, item)
    return [st] if st else []


def passes_states(states: Any, key: str, item: Any) -> bool:
    """The States filter: True when the alert is in one of `states`.

    An empty or missing list is no filter. An alert whose state cannot be
    known passes — the catalog's rule for every filter is never to drop an
    alert over missing metadata.
    """
    if not states or not isinstance(states, (list, tuple)):
        return True
    wanted = {state_code(s) for s in states} - {None}
    if not wanted:
        return True
    found = alert_states(key, item)
    return not found or any(st in wanted for st in found)


def general_picker_types() -> Dict[str, str]:
    """Types offered in the generic setup picker and by "Enable All".

    Radio summary opts out via generalPicker:false — it has its own setup flow.
    """
    return {
        t['key']: t['botLabel']
        for t in TYPE_DEFS
        if t.get('generalPicker', True)
    }


def types_for_provider(provider_key: str) -> List[Dict[str, Any]]:
    return [t for t in TYPE_DEFS if t['provider'] == provider_key]


def providers_with_types(general_only: bool = True) -> List[Dict[str, Any]]:
    """Providers that have at least one selectable type, in catalog order.

    The default suits the SUBSCRIPTION picker: no generalPicker:false types
    (radio summary has its own setup flow). The roles picker passes it off —
    assigning a ping role to a type is not the same as subscribing to it, and
    roles were assignable for radio summary before this was grouped by
    provider.
    """
    out = []
    for p in PROVIDERS:
        types = [
            t for t in types_for_provider(p['key'])
            if (not general_only or t.get('generalPicker', True))
        ]
        if types:
            out.append({**p, 'types': types})
    return out


def _get_field(item: Any, path: str) -> Any:
    """Read a dotted path such as 'properties.agency' off a feed record."""
    cur = item
    for part in path.split('.'):
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    return cur


def matches(item: Any, type_key: str) -> bool:
    """Does this feed record belong to this alert type?

    Types that share an upstream feed are told apart by their discriminator —
    the five Victorian agencies off one VicEmergency feed, NT Fire & Rescue vs
    Bushfires NT, BOM land vs marine. A type with no discriminator owns its
    whole feed.
    """
    t = type_def(type_key)
    if not t:
        return False
    disc = t.get('discriminator')
    if not disc:
        return True

    value = _get_field(item, disc['field'])
    value = '' if value is None else str(value)
    if disc.get('caseInsensitive'):
        value = value.upper()

        def norm(x):
            return str(x).upper()
    else:
        def norm(x):
            return str(x)

    if 'equals' in disc:
        return value == norm(disc['equals'])
    if 'notEquals' in disc:
        return value != norm(disc['notEquals'])
    if 'in' in disc:
        return value in {norm(x) for x in disc['in']}
    return True


def _at(data: Any, path: str) -> Any:
    """The value at a dotted path ('data.warnings'), or None where it isn't."""
    for key in path.split('.'):
        if not isinstance(data, dict):
            return None
        data = data.get(key)
    return data


def items_from(data: Any, type_key: str) -> List[Any]:
    """Pull this type's records out of its endpoint's response body.

    itemsPath is a dotted path to the list ('features', 'data.warnings' — a
    feed on /api/v1/ that is not GeoJSON comes wrapped in {data: ...}), is ''
    for a bare list, or a list of candidate paths where upstream is
    inconsistent about capitalisation. The discriminator then narrows a
    shared feed.
    """
    t = type_def(type_key)
    if not t:
        return []

    path = t.get('itemsPath', '')
    if not path:
        items = data if isinstance(data, list) else []
    elif isinstance(path, list):
        items = []
        for candidate in path:
            found = _at(data, candidate)
            if isinstance(found, list):
                items = found
                break
    else:
        items = _at(data, path)
        if not isinstance(items, list):
            items = []

    if t.get('discriminator'):
        items = [i for i in items if matches(i, type_key)]
    return items
