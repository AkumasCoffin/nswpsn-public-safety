"""
Checks the pager card for an FRNSW page placed at its station: it must name the
station and say the location is the station, not the incident. An ordinary
incident-located page must not carry that note.

Run: python test_pager_station_card.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import discord  # noqa: E402
from embeds import EmbedBuilder  # noqa: E402

FAILS = []


def check(cond, msg):
    print(('ok   ' if cond else 'FAIL ') + msg)
    if not cond:
        FAILS.append(msg)


def card_text(container):
    out = []
    for item in container.walk_children() if hasattr(container, 'walk_children') else container.children:
        if isinstance(item, discord.ui.TextDisplay):
            out.append(item.content)
        elif isinstance(item, discord.ui.Button):
            # Footer links render as link buttons (Components V2).
            out.append(f'[button] {item.label}')
    return '\n'.join(out)


builder = EmbedBuilder()

station_msg = {
    'raw': 'FRINC TYPE: AFA TURNOUT: 86 INC: 187587-22092026',
    'capcode': '0108611',
    'incident_id': '187587-22092026',
    'type': 'AFA',
    'category': 'TURNOUT',
    'alias': 'Penrith Fire Station - MW1',
    'agency': 'FRNSW',
    'coordinates': {'lat': -33.754858, 'lon': 150.70228},
    'timestamp': '2026-12-12T12:00:00',
    'location': 'station',
    'station': {'number': '086', 'name': 'Penrith Fire Station', 'zone': 'MW1', 'via': 'turnout'},
}
text = card_text(builder.build_pager_container(station_msg))
check('Penrith Fire Station' in text, 'station card names the station')
check('not the incident' in text, 'station card says the location is not the incident')
check('Station map' in text, 'station card labels its map link as the station')

incident_msg = dict(station_msg, location='incident', station=None,
                    raw='CVDO - 26-121910 - MVA - INCIDENT CALL - X ST - [151.2,-33.8]',
                    agency='NSWRFS', type='MVA', category='INCIDENT CALL')
text = card_text(builder.build_pager_container(incident_msg))
check('not the incident' not in text, 'incident card carries no station note')
check('Map' in text and 'Station map' not in text, 'incident card keeps its plain map link')

if FAILS:
    print(f'\n{len(FAILS)} failed')
    sys.exit(1)
print('\nall passed')
