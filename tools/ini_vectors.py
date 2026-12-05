# SPDX-License-Identifier: MIT
"""Read the hand-written INI cases for fixed-size foreign language callers."""
import csv
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / 'tests/vectors/ini-lookup.tsv'


def vectors():
    with SOURCE.open() as source:
        return [(bytes.fromhex(row['request_hex']), int(row['capacity']),
                 int(row['field']), int(row['expected']))
                for row in csv.DictReader(source, delimiter='\t')]


def statements(start, assign, probe):
    """Skip redundant stores to fit the same case corpus in CP/M applications."""
    lines = []
    previous = b''
    for request, capacity, field, expected in vectors():
        if len(request) <= 127:
            lines.extend(assign(index + start, octet) for index, octet in enumerate(request)
                         if index >= len(previous) or previous[index] != octet)
            previous = request
        lines.append(probe(len(request), capacity, field, expected))
    return '\n'.join(lines)
