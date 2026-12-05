#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay the packed BCD byte vectors and all 256 byte encodings on ACK."""
from ack_array_replay import Module, ROOT, replay
from bcd_decode_vectors import cases

fixtures = ROOT / 'tests/bcd_decode-ack'


def prepare(work):
    vectors = cases()
    probes = '\n'.join(f'Probe({value}, {expected});' for value, expected in vectors)
    for extension, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        filename = 'check.' + extension
        template = (fixtures / filename).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'{filename}: expected exactly one shared-vector marker')
        (work / filename).write_text(template.replace(marker, probes))

    statements = []
    for value, expected in vectors:
        statements.extend([f'A% = {value}', 'CALL clbbcddecode(A%,R%)',
                           f'IF R% <> {expected} THEN 900'])
    statements.append('RETURN')
    shared = '\n'.join(f'{line} {statement}' for line, statement in enumerate(statements, 10000))
    template = (fixtures / 'check.bas').read_text()
    wide = ('6000 A% = 32767\n6010 A% = A% + A% + 91\n6020 CALL clbbcddecode(A%,R%)\n'
            '6030 IF R% <> -1 THEN 900\n6040 RETURN')
    for filename, extra in [('check.bas', '6000 RETURN'), ('wide.bas', wide)]:
        (work / filename).write_text(f'{template}{extra}\n{shared}\n')
    return len(vectors)


if __name__ == '__main__':
    replay(Module('crisp.bcd_decode', ROOT / 'c/core/bcd_decode.c', fixtures, 'CrispBCD.def',
                  'bcd_decode_adapter.c', 'bcd_decode_adapter.c', b'crisp_bcd_decode',
                  b'crisp_bcd_decode', b'BCD OK'), prepare, __file__)
