# SPDX-License-Identifier: MIT
"""Load the shared table and check the expected roots against Python's integer oracle."""
import csv
import math

from catalog_evidence import ROOT


def cases():
    with (ROOT / 'tests/vectors/isqrt.tsv').open() as stream:
        for row in csv.DictReader(stream, delimiter='\t'):
            value, root = int(row['value']), int(row['root'])
            expected = math.isqrt(value) if 0 <= value <= 32767 else -1
            if expected != root:
                raise ValueError(f'Incorrect root for {value}: {root}, expected {expected}')
            yield value, root
