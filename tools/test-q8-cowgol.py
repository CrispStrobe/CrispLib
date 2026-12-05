#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute signed Q8 multiplication from Cgen and Cowgol's direct EM adapters."""
import csv

from cowgol_replay import CombinedFixture, Module, ROOT, replay


if __name__ == '__main__':
    fixtures = ROOT / 'tests/q8-cowgol'
    with (ROOT / 'tests/vectors/q8.tsv').open() as source:
        calls = [f"Probe({int(r['a'])}, {int(r['b'])}, {int(r['expected'])});"
                 for r in csv.DictReader(source, delimiter='\t')]
    if not calls:
        raise ValueError('missing Q8 vectors')
    calls.append('print("q8 OK"); print_nl();')
    combined = CombinedFixture(fixtures / 'combined.cow', b'combined OK\n',
                               tuple((ROOT / f'c/core/{name}.c', f'crisp/{name}.h')
                                     for name in ('crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini')))
    replay(Module('crisp.q8', ROOT / 'c/core/q8.c', fixtures / 'q8.cow',
                  'crisp/q8.h', 'cl_q8_mul_sat', b'q8 OK\n', '\n'.join(calls)),
           __file__, combined=combined)
