"""
Checks for a preset's States filter and the poller's re-baseline guard.

The States filter is alert_catalog.passes_states, which preset_alert_matches
in bot.py calls; bot.py itself needs discord.py, so this tests the helpers
directly and checks the gate is wired to them. The guard is exercised through
AlertPoller with a fake database: aiohttp and python-dotenv are stubbed when
they are not installed, and nothing touches a real database or network.

Run: python test_preset_states.py
"""
import asyncio
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

# alert_poller imports these at module level; neither is needed here.
sys.modules.setdefault('dotenv', types.SimpleNamespace(load_dotenv=lambda *a, **k: None))
try:
    import aiohttp  # noqa: F401
except ImportError:
    sys.modules['aiohttp'] = types.SimpleNamespace(ClientSession=object, ClientTimeout=object)

import alert_catalog  # noqa: E402
import alert_poller  # noqa: E402

FAILS = []


def check(cond, msg):
    print(('ok   ' if cond else 'FAIL ') + msg)
    if not cond:
        FAILS.append(msg)


def road(state):
    return {'type': 'Feature', 'geometry': {'type': 'Point', 'coordinates': [150.0, -33.0]},
            'properties': {'title': 'Roadwork', 'state': state}}


# --- state of an alert -----------------------------------------------------
check(alert_catalog.state_code('nsw') == 'NSW', 'a code in any case')
check(alert_catalog.state_code('Western Australia') == 'WA', 'a full name')
check(alert_catalog.state_code('Aotearoa') is None and alert_catalog.state_code('') is None, 'anything else is unknown')
check(alert_catalog.home_state('rfs') == 'NSW' and alert_catalog.home_state('cfa') == 'VIC', 'home states from the catalog')
check(alert_catalog.home_state('bom_land') is None and alert_catalog.home_state('firms') is None, 'no home state for types spanning states')
check(alert_catalog.alert_state('traffic_roadwork', road('QLD')) == 'QLD', "a record's own properties.state")
check(alert_catalog.alert_state('rfs', {'properties': {'title': 'Fire'}}) == 'NSW', 'the home state when the record has none')
check(alert_catalog.alert_state('rfs', {'properties': {'state': 'VIC'}}) == 'VIC', 'the record wins over the home state')
check(alert_catalog.alert_state('wire_article', {'state': 'SA'}) == 'SA', "a flat record's top-level state")
check(alert_catalog.alert_state('pager', {'capcode': '123'}) is None, 'unknown when neither is there')

# --- the States filter -----------------------------------------------------
P = alert_catalog.passes_states
check(P(None, 'traffic_roadwork', road('QLD')) and P([], 'traffic_roadwork', road('QLD')), 'no list is no filter')
check(P(['NSW', 'ACT'], 'traffic_roadwork', road('ACT')), 'a state in the list passes')
check(not P(['NSW'], 'traffic_roadwork', road('QLD')), 'a state not in the list is dropped')
check(not P(['NSW'], 'qfd', {'properties': {'title': 'Grass fire'}}), "the type's home state is used when the record has none")
check(P(['QLD'], 'qfd', {'properties': {'title': 'Grass fire'}}), '...and passes when it is in the list')
check(P(['NSW'], 'bom_land', {'title': 'Severe weather'}), 'an alert whose state is unknown passes')
shared = {'title': 'Sheep graziers', 'state': 'NSW', 'states': ['NSW', 'ACT']}
check(P(['ACT'], 'bom_land', shared) and P(['NSW'], 'bom_land', shared), 'a BOM warning for two states passes for either')
check(not P(['QLD'], 'bom_land', shared), '...and not for a third')
check(P(['NSW'], 'pager', {'capcode': '123'}), '...pager included')
check(P(['nsw'], 'traffic_roadwork', road('NSW')), 'the list is read in any case')
check(P(['nope'], 'traffic_roadwork', road('QLD')), 'a list of nothing known is no filter')

# --- the gate is wired -------------------------------------------------------
with open(os.path.join(HERE, 'bot.py'), encoding='utf-8') as fh:
    BOT = fh.read()
gate = BOT[BOT.index('def preset_alert_matches'):BOT.index('# Default-preset helpers')]
check("alert_catalog.passes_states(f.get('states'), alert_type, alert_data)" in gate,
      'preset_alert_matches applies the States filter')


# --- the re-baseline guard -------------------------------------------------
class FakeDB:
    def __init__(self):
        self.seen = set()

    def get_presets_for_alert_type(self, t):
        return [{'id': 1}]

    def mark_alerts_seen_batch(self, batch):
        self.seen.update(batch)

    def filter_unseen_alerts(self, alerts):
        return [a for a in alerts if a not in self.seen]


async def cycle_with(total, new, alert_type='traffic_roadwork'):
    """Bootstrap a feed of `total` items, then swap `new` of them for unseen ids."""
    db = FakeDB()
    p = alert_poller.AlertPoller('http://x', 'k', db)
    p._extract_items = lambda t, d: [{'id': x} for x in d['ids']]
    p._get_alert_id = lambda t, item: item['id']
    p._get_alert_timestamp = lambda t, item: alert_poller.datetime.now(alert_poller.timezone.utc)
    loop = asyncio.get_running_loop()
    ids = [f'old-{i}' for i in range(total)]
    await p._new_alerts_for(loop, alert_type, {'ids': ids})
    ids = [f'new-{i}' for i in range(new)] + ids[new:]
    out = await p._new_alerts_for(loop, alert_type, {'ids': ids})
    again = await p._new_alerts_for(loop, alert_type, {'ids': ids})
    return out, again, db


out, again, db = asyncio.run(cycle_with(300, 201))
check(out == [] and again == [], '201 of 300 new at once: re-baselined, nothing posted, nothing next cycle')
check(('traffic_roadwork', 'new-0') in db.seen, '...and the new ids are marked seen')
out, _, _ = asyncio.run(cycle_with(1000, 150))
check(len(out) == 150, '150 of 1000 new: an ordinary burst, all alerted')
out, _, _ = asyncio.run(cycle_with(300, 200))
check(len(out) == 200, 'exactly 200 new is under the bar: alerted')
out, _, _ = asyncio.run(cycle_with(220, 210))
check(out == [], '210 of 220 new: re-baselined')
# FIRMS: an afternoon satellite pass is most of a feed that starts each UTC day.
out, again, _ = asyncio.run(cycle_with(300, 280, 'firms'))
check(len(out) == 280 and again == [], 'firms is exempt: 280 of 300 new hotspots all alerted, once')


async def states_cycle(old, swap):
    """Bootstrap a road feed of {state: count} records, then give `swap` {state: n} of them new ids."""
    db = FakeDB()
    p = alert_poller.AlertPoller('http://x', 'k', db)
    p._extract_items = lambda t, d: d['items']
    p._get_alert_id = lambda t, item: item['properties']['id']
    p._get_alert_timestamp = lambda t, item: alert_poller.datetime.now(alert_poller.timezone.utc)
    loop = asyncio.get_running_loop()

    def rec(state, rid):
        r = road(state)
        r['properties'] = dict(r['properties'], id=rid)
        return r

    items = [rec(s, f'{s}-old-{i}') for s, n in old.items() for i in range(n)]
    await p._new_alerts_for(loop, 'traffic_roadwork', {'items': items})
    swapped = []
    for s, n in old.items():
        k = swap.get(s, 0)
        swapped += [rec(s, f'{s}-new-{i}') for i in range(k)] + [rec(s, f'{s}-old-{i}') for i in range(k, n)]
    out = await p._new_alerts_for(loop, 'traffic_roadwork', {'items': swapped})
    return sorted(a['id'] for a in out), db


# SA's roadworks becoming one record per job: 405 new ids in a feed of 1,184.
feed = {'NSW': 320, 'QLD': 329, 'SA': 405, 'VIC': 13, 'ACT': 117}
out, db = asyncio.run(states_cycle(feed, {'SA': 405, 'NSW': 1}))
check(out == ['NSW-new-0'], "one state's ids all new: that state re-baselined, the others' news alerted")
check(('traffic_roadwork', 'SA-new-0') in db.seen, '...and its new ids are marked seen')
out, _ = asyncio.run(states_cycle(feed, {'ACT': 40, 'QLD': 3}))
check(len(out) == 43, "40 of a state's 117 new: an ordinary burst, alerted")
out, _ = asyncio.run(states_cycle(feed, {'VIC': 13}))
check(len(out) == 13, 'all of a small state new, under the floor of 50: alerted')
out, _ = asyncio.run(states_cycle({'NSW': 100}, {'NSW': 60}))
check(len(out) == 60, 'a feed of one state keeps the feed-wide test only: 60 of 100 alerted')

# --- BOM: a state's feed read for the first time ---------------------------
def bom(warnings, read=None):
    """An API answer: warnings as (title, states); `read` the land feeds read, None for an old API."""
    body = {'warnings': [{'title': t, 'issued': 'x', 'category': 'land', 'state': s[0], 'states': s} for t, s in warnings]}
    if read is not None:
        body['feeds'] = [{'state': s, 'category': 'land', 'updatedAt': '2026-12-23T12:00:00Z' if s in read else None}
                         for s in ('NSW', 'ACT', 'QLD')]
    return {'data': body}


async def bom_cycles(*answers):
    p = alert_poller.AlertPoller('http://x', 'k', FakeDB())
    loop = asyncio.get_running_loop()
    return [[a['data']['title'] for a in await p._new_alerts_for(loop, 'bom_land', ans)] for ans in answers]


N, Q = ('nsw', ['NSW']), ('qld', ['QLD'])
out = asyncio.run(bom_cycles(bom([N]), bom([N, Q], ['NSW', 'QLD']), bom([N, Q, ('qld2', ['QLD'])], ['NSW', 'QLD'])))
check(out == [[], [], ['qld2']], 'an API gaining the other states: their current warnings are a baseline, the next one posts')
out = asyncio.run(bom_cycles(bom([N], ['NSW']), bom([N, Q, ('nsw2', ['NSW'])], ['NSW', 'QLD'])))
check(out == [[], ['nsw2']], "a feed first read late is a baseline, and another state's news still posts")
out = asyncio.run(bom_cycles(bom([N], ['NSW']), bom([N, ('both', ['NSW', 'ACT'])], ['NSW', 'ACT'])))
check(out == [[], ['both']], 'new in a followed state too: posts')

print('\nFAILED:' if FAILS else '\nALL PASSED', *FAILS, sep='\n  ')
sys.exit(1 if FAILS else 0)
