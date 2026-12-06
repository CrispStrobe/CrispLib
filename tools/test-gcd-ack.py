#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the standalone and C-backed integer greatest common divisor on each ACK machine."""
from ack_array_replay import Module, ROOT, replay
from gcd_vectors import gcd_cases

fixtures = ROOT / 'tests/gcd-ack'


def prepare(work):
    cases = gcd_cases()
    probes = '\n'.join(f'Probe({a}, {b}, {expected});' for a, b, expected in cases)
    for ext, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        template = (fixtures / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, probes))
    statements = []
    for a, b, expected in cases:
        statements.extend([f'A% = {a}', f'B% = {b}', 'CALL clbgcd(A%,B%,D%)',
                           f'IF D% <> {expected} THEN 900'])
    statements.append('RETURN')
    vectors = '\n'.join(f'{10000 + i} {s}' for i, s in enumerate(statements))
    template = (fixtures / 'check.bas').read_text()
    for file, extra in [('check.bas', '6000 RETURN'), ('wide.bas',
            '6000 A% = 32767\n6005 A% = A% + A% + 3\n6010 B% = 2\n6020 CALL clbgcd(A%,B%,D%)\n'
            '6030 IF D% <> -1 THEN 900\n6040 RETURN')]:
        (work / file).write_text(template + extra + '\n' + vectors + '\n')
    return len(cases)


if __name__ == '__main__':
    replay(Module('crisp.gcd', ROOT / 'c/core/gcd.c', fixtures, 'CrispGCD.def',
                  'gcd_adapter.c', 'gcd_adapter.c', b'crisp_gcd',
                  b'crisp_gcd', b'GCD OK'), prepare, __file__)
