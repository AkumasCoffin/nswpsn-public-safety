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


def preset(capcodes=None, types=None, agencies=None, **extra):
    block = build_pager_filters(types or [], agencies or [])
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
check(pager_message_matches(preset('12345'), {'capcode': '0012345'}), 'capcode leading zeros ignored (message side)')
check(pager_message_matches(preset('0012345'), {'capcode': '12345'}), 'capcode leading zeros ignored (preset side)')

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
check(normalise_agency('Volunteer Rescue Association') == 'VRA', 'Pagermon VRA name -> VRA')
check(normalise_agency('Faulconbridge Brigade') == 'FAULCONBRIDGE BRIGADE', 'unknown agency passes through upper-cased')

# Within a filter any value matches; across filters every one set must match.
p_and = preset('SNSTGEO, SNHUSKI', types=['MVA', 'Bush Fire'])
check(pager_message_matches(p_and, MVA_RFS), 'one capcode + one type from each list -> match')
check(pager_message_matches(p_and, {'capcode': 'SNHUSKI', 'type': 'bush fire'}), 'other capcode + other type -> match')
check(not pager_message_matches(p_and, STOP), 'capcode ok, type not -> miss')
check(not pager_message_matches(p_and, {'capcode': 'Z', 'type': 'MVA'}), 'type ok, capcode not -> miss')
check(not pager_message_matches(preset('SNSTGEO', agencies=['SES']), MVA_RFS), 'agency fails -> miss')

# A match key left by the old All/Any toggle is ignored.
legacy = {'pager_capcodes': 'SNSTGEO', 'filters': {'pager': {'types': ['Bush Fire'], 'match': 'any'}}}
check(not pager_message_matches(legacy, MVA_RFS), 'legacy match:any is ignored (still and across filters)')

# Storage shape.
check(build_pager_filters([], []) == {}, 'nothing set -> empty block')
check(build_pager_filters(['MVA'], ['rfs', 'NSWRFS']) == {'types': ['MVA'], 'agencies': ['NSWRFS']},
      'agencies de-duplicated')
check(get_pager_filters({'filters': {'pager': 'junk'}}) == {'types': [], 'agencies': []}, 'malformed block reads as empty')
check(split_list(' MVA, Bush  Fire ,,MVA') == ['MVA', 'Bush Fire'], 'slash-command list parsing')

# Other filter keys are untouched by the pager block.
check(pager_message_matches(preset(types=['MVA'], keywords_include=['x']), MVA_RFS),
      'pager filter ignores the other filter keys (they are applied separately)')

# Description.
check(describe_pager_filters({}) == 'all messages', 'describe: nothing set')
check(describe_pager_filters(preset('A,B')) == 'capcodes: `A`, `B`', 'describe: capcodes only')
d = describe_pager_filters(preset('A', types=['MVA'], agencies=['SES']))
check(d == 'capcodes: `A` · types: MVA · agencies: SES', 'describe: all three')

if FAILS:
    print(f'\n{len(FAILS)} failed')
    sys.exit(1)
print('\nall passed')
