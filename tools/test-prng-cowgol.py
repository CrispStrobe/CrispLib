#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the scalar PRNG through Cowgol Cgen and the direct EM ABI."""
import csv

from cowgol_replay import CombinedFixture, Module, ROOT, replay


def shared_cases():
    with (ROOT / 'tests/vectors/prng.tsv').open() as source:
        lines = [f"Probe({int(row['state'])}, {int(row['next'])});"
                 for row in csv.DictReader(source, delimiter='\t')]
    if not lines:
        raise ValueError('missing PRNG vectors')
    lines.append('print("prng OK"); print_nl();')
    return '\n'.join(lines)


if __name__ == '__main__':
    combined = CombinedFixture(ROOT / 'tests/prng-cowgol/combined.cow', b'combined OK\n',
                               tuple((ROOT / f'c/core/{name}.c', f'crisp/{name}.h')
                                     for name in ('crc16', 'search', 'sort')))
    replay(Module('crisp.prng', ROOT / 'c/core/prng.c', ROOT / 'tests/prng-cowgol/prng.cow',
                  'crisp/prng.h', 'cl_prng_next', b'prng OK\n', shared_cases()),
           __file__, combined=combined)
