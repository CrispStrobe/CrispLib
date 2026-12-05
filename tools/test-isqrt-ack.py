#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the standalone and C-backed integer square root on each ACK machine."""
from ack_array_replay import Module, ROOT, replay
from isqrt_vectors import cases

fixtures = ROOT / 'tests/isqrt-ack'


def prepare(work):
    vectors = list(cases())
    probes = '\n'.join(f'Probe({value}, {expected});' for value, expected in vectors)
    for ext, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        template = (fixtures / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, probes))
    statements = []
    for value, expected in vectors:
        statements.extend([f'A% = {value}', 'CALL clbisqrt(A%,D%)',
                           f'IF D% <> {expected} THEN 900'])
    statements.append('RETURN')
    basic_lines = '\n'.join(f'{10000 + i} {s}' for i, s in enumerate(statements))
    template = (fixtures / 'check.bas').read_text()
    for file, extra in [('check.bas', '6000 RETURN'), ('wide.bas',
            '6000 A% = 32767\n6005 A% = A% + A% + 3\n6020 CALL clbisqrt(A%,D%)\n'
            '6030 IF D% <> -1 THEN 900\n6040 RETURN')]:
        (work / file).write_text(template + extra + '\n' + basic_lines + '\n')
    return len(vectors)


if __name__ == '__main__':
    replay(Module('crisp.isqrt', ROOT / 'c/core/isqrt.c', fixtures, 'CrispISqrt.def',
                  'isqrt_adapter.c', 'isqrt_adapter.c', b'cl_isqrt',
                  b'cl_isqrt', b'ISQRT OK'), prepare, __file__)
