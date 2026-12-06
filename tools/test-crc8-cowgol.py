#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the streaming checksum in Cowgol's Cgen and EM routes."""
import csv

from cowgol_replay import CombinedFixture, Module, ROOT, replay


if __name__ == '__main__':
    fixtures = ROOT / 'tests/crc8-cowgol'
    with (ROOT / 'tests/vectors/crc8.tsv').open() as vectors:
        cases = [f"Probe({int(r['state'])}, {int(r['octet'])}, {int(r['expected'])});"
                 for r in csv.DictReader(vectors, delimiter='\t')]
    if not cases:
        raise ValueError('Missing CRC-8 vectors')
    cases.append('print("CRC8 OK"); print_nl();')
    companions = tuple((ROOT / f'c/core/{m}.c', f'crisp/{m}.h') for m in
                       ('crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini', 'q8', 'base64'))
    replay(Module('crisp.crc8', ROOT / 'c/core/crc8.c', fixtures / 'crc8.cow',
                  'crisp/crc8.h', 'crisp_crc8_update', b'CRC8 OK\n', '\n'.join(cases)), __file__,
           combined=CombinedFixture(fixtures / 'combined.cow', b'combined OK\n', companions))
