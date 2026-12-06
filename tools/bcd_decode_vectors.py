# SPDX-License-Identifier: MIT
import csv

from catalog_evidence import ROOT


def cases():
    with (ROOT / 'tests/vectors/bcd_decode.tsv').open() as stream:
        return [(int(row['value']), int(row['expected']))
                for row in csv.DictReader(stream, delimiter='\t')]
