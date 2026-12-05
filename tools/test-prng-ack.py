#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the common scalar PRNG vectors in standalone and C-backed ACK languages."""
import csv

from ack_array_replay import Module, ROOT, replay

FIXTURES = ROOT / 'tests/prng-ack'


def prepare_sources(work):
    with (ROOT / 'tests/vectors/prng.tsv').open() as source:
        cases = [(int(row['state']), int(row['next'])) for row in csv.DictReader(source, delimiter='\t')]
    if not cases:
        raise ValueError('missing PRNG vectors')
    statements = '\n'.join(f'Probe({seed}, {expected});' for seed, expected in cases)
    for ext, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, statements))

    basic = []
    for seed, expected in cases:
        basic.extend([f'X% = {seed}', 'CALL clbprng(X%,R%)', f'IF R% <> {expected} THEN 900',
                      f'IF X% <> {seed} THEN 900'])
    basic.append('RETURN')
    numbered = [f'{10000 + i} {line}' for i, line in enumerate(basic)]
    template = (FIXTURES / 'check.bas').read_text().splitlines()
    for name, extra in [('check.bas', ['6000 RETURN']), ('wide.bas', [
            '6000 X% = 32767', '6005 X% = X% + X% + 3', '6010 CALL clbprng(X%,R%)', '6020 IF R% <> 0 THEN 900', '6030 RETURN'])]:
        (work / name).write_text('\n'.join(template + extra + numbered) + '\n')
    return len(cases)


if __name__ == '__main__':
    replay(Module('crisp.prng', ROOT / 'c/core/prng.c', FIXTURES, 'CrispPRNG.def',
                  'prng_adapter.c', 'prng_adapter.c', b'cl_prng_next', b'cl_prng_next',
                  b'PRNG OK'), prepare_sources, __file__)
