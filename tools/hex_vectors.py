# SPDX-License-Identifier: MIT
"""Read the fixed-block language fixtures' shared hexadecimal decoding vectors."""
import csv
from pathlib import Path


def vectors():
    path = Path(__file__).resolve().parents[1] / 'tests/vectors/hex.tsv'
    with path.open(newline='') as stream:
        rows = [(bytes.fromhex(row['source_hex']), int(row['capacity']),
                 int(row['status']), bytes.fromhex(row['output_hex']))
                for row in csv.DictReader(stream, delimiter='\t')]
    if not rows or any(len(src) > 16 or not 0 <= cap <= 16 or len(out) > cap or
                       status and out for src, cap, status, out in rows):
        raise ValueError('invalid or unrepresentable 16-octet fixture vector')
    return rows
