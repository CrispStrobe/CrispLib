# SPDX-License-Identifier: MIT
import csv

from catalog_evidence import ROOT


def cases():
    with (ROOT / 'tests/vectors/ceildiv.tsv').open() as stream:
        return [(int(row['n']), int(row['d']), int(row['expected']))
                for row in csv.DictReader(stream, delimiter='\t')]
