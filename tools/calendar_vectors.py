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
