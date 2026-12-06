#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the standalone and C-backed population count on each ACK machine."""
from ack_array_replay import Module, ROOT, replay
from popcount16_vectors import cases

fixtures = ROOT / 'tests/popcount16-ack'


def prepare(work):
    vectors = list(cases())
    probes = '\n'.join(f'Probe({a}, {b}, {expected});' for a, b, expected in vectors)
    for ext, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        template = (fixtures / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, probes))
    statements = []
    for a, b, expected in vectors:
        statements.extend([f'A% = {a}', f'B% = {b}', 'CALL clbpop16(A%,B%,D%)',
                           f'IF D% <> {expected} THEN 900'])
    statements.append('RETURN')
    basic_lines = '\n'.join(f'{10000 + i} {s}' for i, s in enumerate(statements))
    template = (fixtures / 'check.bas').read_text()
    for file, extra in [('check.bas', '6000 RETURN'), ('wide.bas',
            '6000 A% = 32767\n6005 A% = A% + A% + 3\n6010 B% = 2\n6020 CALL clbpop16(A%,B%,D%)\n'
            '6030 IF D% <> -1 THEN 900\n6040 RETURN')]:
        (work / file).write_text(template + extra + '\n' + basic_lines + '\n')
    return len(vectors)


if __name__ == '__main__':
    replay(Module('crisp.popcount16', ROOT / 'c/core/popcount16.c', fixtures, 'CrispPop16.def',
                  'popcount16_adapter.c', 'popcount16_adapter.c', b'crisp_popcount16',
                  b'crisp_popcount16', b'POP16 OK'), prepare, __file__)
