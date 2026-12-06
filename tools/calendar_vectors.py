# SPDX-License-Identifier: MIT
import csv

from catalog_evidence import ROOT


def calendar_cases():
    with (ROOT / 'tests/vectors/calendar.tsv').open() as stream:
        cases = [(int(r['year']), int(r['month']), int(r['days']))
                 for r in csv.DictReader(stream, delimiter='\t')]
    if not cases:
        raise ValueError('missing calendar vectors')
    return cases


def date_cases():
    with (ROOT / 'tests/vectors/date-valid.tsv').open() as stream:
        cases = [(int(r['year']), int(r['month']), int(r['day']), int(r['valid']))
                 for r in csv.DictReader(stream, delimiter='\t')]
    if not cases:
        raise ValueError('missing date vectors')
    return cases
