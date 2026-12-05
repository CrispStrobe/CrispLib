#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise section/key lookups through all three foreign ACK calling conventions."""
from ack_array_replay import Module, ROOT, replay
from ini_vectors import statements, vectors

FIXTURES = ROOT / 'tests/ini-ack'


def prepare_sources(work):
    cases = vectors()
    if not cases:
        raise ValueError('INI lookup vectors are missing')
    for ext, start, marker in [('p', 1, '{ SHARED CASES }'), ('mod', 0, '(* SHARED CASES *)')]:
        source = statements(start, lambda i, b: f'src[{i}] := CHR({b});',
                            lambda n, c, f, e: f'Probe({n}, {c}, {f}, {e});')
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing case insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, source))

    rows = ['-1,0,-1,-4']
    for request, capacity, field, expected in cases:
        rows.append(f'{len(request)},{capacity},{field},{expected}')
        if len(request) <= 127:
            rows.extend(','.join(map(str, request[i:i+16])) for i in range(0, len(request), 16))
    rows.append('-999,0,0,0')
    data = ''.join(f'{10000+i} DATA {row}\n' for i, row in enumerate(rows))
    template = (FIXTURES / 'check.bas').read_text()
    (work / 'check.bas').write_text(template + '6000 RETURN\n' + data)
    # A 32-bit BASIC integer with valid ASCII in its low 16 bits must be rejected.
    wide = ('6000 A%(0)=32767\n6005 A%(0)=A%(0)+A%(0)+12\n'
            '6010 CALL clbini(A%(0),N%,C%,F%,R%)\n6020 IF R% <> -1 THEN 900\n6030 RETURN\n')
    (work / 'wide.bas').write_text(template + wide + data)
    return len(cases)


if __name__ == '__main__':
    replay(Module('crisp.ini', ROOT / 'c/core/ini.c', FIXTURES, 'CrispINI.def',
                  'ini_adapter.c', 'ini_adapter.c', b'cl_ini_field', b'cl_ini_field',
                  b'INI OK', standalone_pascal=False), prepare_sources, __file__)
