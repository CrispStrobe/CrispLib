#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run native Pascal and the Pascal, Modula-2 and BASIC calls to C on ACK."""
import csv

from ack_array_replay import Module, ROOT, replay

FIXTURES = ROOT / 'tests/crc8-ack'


def prepare_sources(work):
    with (ROOT / 'tests/vectors/crc8.tsv').open() as source:
        cases = [(int(r['state']), int(r['octet']), int(r['expected']))
                 for r in csv.DictReader(source, delimiter='\t')]
    if not cases:
        raise ValueError('Missing CRC-8 vectors')
    calls = '\n'.join(f'Probe({a}, {b}, {expected});' for a, b, expected in cases)
    for ext, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'Missing vector insertion point in {ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, calls))
    basic = (FIXTURES / 'check.bas').read_text()
    statements = []
    for a, b, expected in cases:
        statements.extend([f'A%={a}', f'B%={b}', 'CALL clbcrc8(A%,B%,R%)',
                           f'IF R% <> {expected} THEN 900'])
    statements.append('RETURN')
    basic += ''.join(f'{1000 + i} {line}\n' for i, line in enumerate(statements))
    for name in ('check.bas', 'wide.bas'):
        (work / name).write_text(basic)
    return len(cases)


if __name__ == '__main__':
    replay(Module('crisp.crc8', ROOT / 'c/core/crc8.c', FIXTURES, 'CrispCRC8.def',
                  'crc8_adapter.c', 'crc8_adapter.c', b'crisp_crc8_update',
                  b'crisp_crc8_update', b'CRC8 OK'), prepare_sources, __file__)
