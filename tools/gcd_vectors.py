# SPDX-License-Identifier: MIT
import csv
from catalog_evidence import ROOT


def gcd_cases():
    with (ROOT / 'tests/vectors/gcd.tsv').open() as stream:
        return [(int(row['a']), int(row['b']), int(row['expected']))
                for row in csv.DictReader(stream, delimiter='\t')]
