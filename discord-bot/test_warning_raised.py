"""
A fire whose warning level rises posts again, though its status has not moved.

Ids for the incident feeds are guid + status, so Pata (SA, 22 Dec 2026) posted
once as an ordinary grass fire and not when it became an Emergency Warning: it
was "Going" the whole time.

Runs against a throwaway SQLite file. Run: python test_warning_raised.py
"""
import asyncio
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
os.environ.pop('BOT_DATABASE_URL', None)

import database  # noqa: E402
from alert_poller import AlertPoller  # noqa: E402
from embeds import EmbedBuilder  # noqa: E402

FAILS = []


def check(cond, msg):
    print(('ok   ' if cond else 'FAIL ') + msg)
    if not cond:
        FAILS.append(msg)


db = database.Database(os.path.join(tempfile.mkdtemp(), 'seen.db'))
db.init_db()


def fire(level='', status='Going', guid='sa:cfs:F1'):
    return {'type': 'Feature', 'geometry': {'type': 'Point', 'coordinates': [140.5, -34.6]},
            'properties': {'guid': guid, 'title': 'Grass Fire - PATA', 'status': status, 'alertLevel': level}}


def new_poller():
    return AlertPoller('http://x', 'k', db)


def poll(poller, *items, kind='sa_cfs'):
    async def go():
        return await poller._new_alerts_for(asyncio.get_running_loop(), kind, {'features': list(items)})
    return asyncio.run(go())


p = new_poller()
other = fire(guid='sa:cfs:F0')
check(poll(p, other) == [], 'the first fetch is the baseline')
got = poll(p, other, fire())
check(len(got) == 1 and 'warning_was' not in got[0], 'a new fire posts as new')
check(poll(p, other, fire()) == [], 'the same fire again is quiet')

got = poll(p, other, fire('Advice'))
check(len(got) == 1 and got[0]['warning_was'] == '', 'a first warning posts')
got = poll(p, other, fire('Emergency Warning'))
check(len(got) == 1 and got[0]['warning_was'] == 'advice', 'a raised warning posts, with what it was')
check(got and got[0]['data']['properties']['alertLevel'] == 'Emergency Warning', 'and carries the new level')
check(poll(p, other, fire('Emergency Warning')) == [], 'and posts once')
check(poll(p, other, fire('Watch and Act')) == [], 'a lowered warning is quiet')
check(len(poll(p, other, fire('Emergency Warning'))) == 1, 'a second rise posts again')

poll(p, other)
check(poll(p, other, fire('Emergency Warning')) == [], 'dropping out of the feed for a poll is not a rise')
got = poll(p, other, fire('Emergency Warning'), fire('Advice'))
check(got == [] and poll(p, other, fire('Advice'), fire('Emergency Warning')) == [],
      'an incident listed twice does not post over and over')

poll(p, other, fire('Advice'))
got = poll(p, other, fire('Watch and Act', status='Contained'))
check(len(got) == 1 and got[0].get('warning_was') == 'advice', 'status and level moving together is one post')

check(poll(new_poller(), other, fire('Emergency Warning')) == [], 'a restart takes the level it finds as the baseline')

# A database error must not swallow the rise.
p = new_poller()
poll(p, fire('Advice', guid='sa:cfs:F2'))
real = db.filter_unseen_alerts


def broken(_):
    raise RuntimeError('db down')


db.filter_unseen_alerts = broken
try:
    poll(p, fire('Emergency Warning', guid='sa:cfs:F2'))
except RuntimeError:
    pass
db.filter_unseen_alerts = real
check(len(poll(p, fire('Emergency Warning', guid='sa:cfs:F2'))) == 1, 'a rise during a database error posts on the next poll')

# The warning feeds key on the level already, and must not post twice.
p = new_poller()
poll(p, fire('Advice', guid='waw:1'), kind='dfes_warning')
got = poll(p, fire('Emergency Warning', guid='waw:1'), kind='dfes_warning')
check(len(got) == 1 and 'warning_was' not in got[0], 'a warning feed posts a raised level once, as before')


def words(alert):
    out = []

    def walk(c):
        if getattr(c, 'content', None):
            out.append(c.content)
        for x in getattr(c, 'children', []) or []:
            walk(x)
    walk(EmbedBuilder().build_alert_container(alert))
    return '\n'.join(out)


base = {'type': 'sa_cfs', 'id': 'x', 'data': fire('Emergency Warning')}
check('**Warning raised** Watch and Act → Emergency Warning' in words({**base, 'warning_was': 'watch_and_act'}),
      'the card says what it rose from')
check('**Warning issued** Emergency Warning' in words({**base, 'warning_was': ''}), 'or that it is the first')
check('Warning raised' not in words(base) and 'Warning issued' not in words(base), 'an ordinary card says neither')

print()
print('FAILED: %d' % len(FAILS) if FAILS else 'All passed')
sys.exit(1 if FAILS else 0)
