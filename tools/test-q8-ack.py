#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the shared Q8 vectors in native Pascal and all three ACK foreign ABIs."""
import csv

from ack_array_replay import Module, ROOT, replay

FIXTURES = ROOT / 'tests/q8-ack'


def prepare_sources(work):
    with (ROOT / 'tests/vectors/q8.tsv').open() as source:
        cases = [(int(r['a']), int(r['b']), int(r['expected']))
                 for r in csv.DictReader(source, delimiter='\t')]
    if not cases:
        raise ValueError('missing Q8 vectors')

    def literal(n):
        # Some 16-bit frontends reject 32768 even when a unary minus follows.
        return '(-32767-1)' if n == -32768 else str(n)

    calls = ['Probe(' + ', '.join('floor16' if n == -32768 else str(n) for n in row) + ');' for row in cases]
    for ext, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, '\n'.join(calls)))
    statements = []
    for a, b, expected in cases:
        statements.extend([f'A%={literal(a)}', f'B%={literal(b)}',
                           'CALL clbq8(A%,B%,R%)', f'IF R% <> {literal(expected)} THEN 900'])
    statements.append('RETURN')
    numbered = ''.join(f'{10000 + i} {line}\n' for i, line in enumerate(statements))
    template = (FIXTURES / 'check.bas').read_text()
    wide = ('5000 A%=32767\n5010 A%=A%+2\n5020 B%=256\n5030 CALL clbq8(A%,B%,R%)\n'
            '5040 IF R% <> 0 THEN 900\n5050 A%=-A%\n5060 CALL clbq8(B%,A%,R%)\n'
            '5070 IF R% <> 0 THEN 900\n5080 RETURN\n')
    (work / 'wide.bas').write_text(template + wide + numbered)
    (work / 'check.bas').write_text(template + '5000 RETURN\n' + numbered)
    return len(cases)


if __name__ == '__main__':
    replay(Module('crisp.q8', ROOT / 'c/core/q8.c', FIXTURES, 'CrispQ8.def',
                  'q8_adapter.c', 'q8_adapter.c', b'cl_q8_mul_sat', b'cl_q8_mul_sat',
                  b'Q8 OK'), prepare_sources, __file__)
