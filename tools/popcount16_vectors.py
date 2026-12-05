# SPDX-License-Identifier: MIT
"""Read and independently verify the shared population-count vectors."""
import csv
from catalog_evidence import ROOT


def cases():
    with (ROOT / 'tests/vectors/popcount16.tsv').open() as stream:
        for row in csv.DictReader(stream, delimiter='\t'):
            high, low, expected = (int(row[k]) for k in ('high', 'low', 'expected'))
            count = ((high << 8) | low).bit_count() if 0 <= high <= 255 and 0 <= low <= 255 else -1
            if count != expected:
                raise ValueError(f'Incorrect expected value for ({high}, {low}): {expected}')
            yield high, low, expected
