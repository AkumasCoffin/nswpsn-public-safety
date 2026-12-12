"""
Checks the pager capcode / incident type / agency filters (pager_filters.py)
that the pager dispatcher in bot.py gates each message on.

Run: python test_pager_filters.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pager_filters import (
    build_pager_filters,
    describe_pager_filters,
    get_pager_filters,
    normalise_agency,
    pager_message_matches,
    split_list,
)

FAILS = []


def check(cond, msg):
    print(('ok   ' if cond else 'FAIL ') + msg)
    if not cond:
        FAILS.append(msg)


def preset(capcodes=None, types=None, agencies=None, match=None, **extra):
    block = build_pager_filters(types or [], agencies or [], match)
    filters = dict(extra)
    if block:
        filters['pager'] = block
    return {'pager_capcodes': capcodes, 'filters': filters}


MVA_RFS = {'capcode': 'SNSTGEO', 'type': 'MVA', 'agency': 'NSWRFS'}
FIRE_SES = {'capcode': 'SEZABC', 'type': 'Bush Fire', 'agency': 'SES'}
STOP = {'capcode': 'SNSTGEO', 'type': 'STOP MESSAGE', 'agency': 'NSWRFS'}

# No filters: everything, as before.
check(pager_message_matches({}, MVA_RFS), 'no filters -> match')
check(pager_message_matches({'filters': None, 'pager_capcodes': ''}, MVA_RFS), 'empty values -> match')

# Capcode alone (the old behaviour).
check(pager_message_matches(preset('snstgeo, X'), MVA_RFS), 'capcode match, case-insensitive')
check(not pager_message_matches(preset('X'), MVA_RFS), 'capcode miss')

# Type alone.
check(pager_message_matches(preset(types=['mva']), MVA_RFS), 'type match, case-insensitive')
check(pager_message_matches(preset(types=['bush  fire']), FIRE_SES), 'type match, spacing-insensitive')
check(not pager_message_matches(preset(types=['MVA']), FIRE_SES), 'type miss')
check(not pager_message_matches(preset(types=['MVA']), STOP), 'stop message dropped by type filter')
check(not pager_message_matches(preset(types=['MVA']), {'capcode': 'A'}), 'message with no type -> miss')

# Agency alone, with the backend's normalisation.
check(pager_message_matches(preset(agencies=['RFS']), MVA_RFS), 'RFS typed -> NSWRFS')
check(pager_message_matches(preset(agencies=['State Emergency Service']), FIRE_SES), 'SES long name')
check(not pager_message_matches(preset(agencies=['SES']), MVA_RFS), 'agency miss')
check(normalise_agency('Ambulance') == 'NSWAS', 'ambulance -> NSWAS')
check(normalise_agency('vra') == 'VRA', 'unknown agency passes through upper-cased')

# All (and), the default.
p_and = preset('SNSTGEO', types=['MVA'])
check(pager_message_matches(p_and, MVA_RFS), 'and: capcode + type both match')
check(not pager_message_matches(p_and, STOP), 'and: capcode ok, type not -> miss')
check(not pager_message_matches(preset('SNSTGEO', agencies=['SES']), MVA_RFS), 'and: agency fails -> miss')

# Any (or).
p_or = preset('SNSTGEO', types=['Bush Fire'], match='any')
check(pager_message_matches(p_or, MVA_RFS), 'or: capcode alone is enough')
check(pager_message_matches(p_or, FIRE_SES), 'or: type alone is enough')
check(not pager_message_matches(p_or, {'capcode': 'Z', 'type': 'MVA', 'agency': 'SES'}), 'or: none match -> miss')
check(pager_message_matches(preset(agencies=['SES'], types=['X'], match='ANY'), FIRE_SES), 'match value is case-insensitive')

# Storage shape.
check(build_pager_filters([], [], 'all') == {}, 'nothing set -> empty block')
check(build_pager_filters(['MVA'], ['rfs', 'NSWRFS'], 'all') == {'types': ['MVA'], 'agencies': ['NSWRFS']},
      'all is the default and not stored; agencies de-duplicated')
check(build_pager_filters([], ['SES'], 'any') == {'agencies': ['SES'], 'match': 'any'}, 'any stored')
check(get_pager_filters({'filters': {'pager': 'junk'}})['match'] == 'all', 'malformed block reads as empty')
check(split_list(' MVA, Bush  Fire ,,MVA') == ['MVA', 'Bush Fire'], 'slash-command list parsing')

# Other filter keys are untouched by the pager block.
check(pager_message_matches(preset(types=['MVA'], keywords_include=['x']), MVA_RFS),
      'pager filter ignores the other filter keys (they are applied separately)')

# Description.
check(describe_pager_filters({}) == 'all messages', 'describe: nothing set')
check(describe_pager_filters(preset('A,B')) == 'capcodes: `A`, `B`', 'describe: capcodes only')
d = describe_pager_filters(preset('A', types=['MVA'], agencies=['SES'], match='any'))
check(d == 'capcodes: `A` · types: MVA · agencies: SES (match any)', 'describe: all three, any')

if FAILS:
    print(f'\n{len(FAILS)} failed')
    sys.exit(1)
print('\nall passed')
