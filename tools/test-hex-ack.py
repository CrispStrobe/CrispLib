#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the standalone Pascal and C-backed fixed-buffer decoder on ACK targets."""
from ack_array_replay import Module, ROOT, replay
from hex_vectors import vectors

FIXTURES = ROOT / 'tests/hex-ack'


def prepare_sources(work):
    cases = vectors()
    for ext, start, marker in [('p', 1, '{ SHARED CASES }'), ('mod', 0, '(* SHARED CASES *)')]:
        lines = []
        for source, capacity, status, expected in cases:
            for name, data in [('src', source), ('wanted', expected)]:
                lines.extend(f'{name}[{i}] := CHR({v});' for i, v in enumerate(data, start))
            lines.append(f'Probe({len(source)}, {capacity}, {status}, {len(expected)});')
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing shared vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, '\n'.join(lines)))

    lines = []
    for source, capacity, status, expected in cases:
        for name, data in [('A%', source), ('E%', expected)]:
            lines.extend(f'{name}({i})={v}' for i, v in enumerate(data))
        lines.extend([f'N%={len(source)}', f'C%={capacity}', f'ST%={status}', f'CT%={len(expected)}',
                      'GOSUB 5000'])
    lines.append('RETURN')
    numbered = ''.join(f'{10000+i} {line}\n' for i, line in enumerate(lines))
    template = (FIXTURES / 'check.bas').read_text()
    (work / 'check.bas').write_text(template + '6000 RETURN\n' + numbered)
    wide = '6000 A%(0)=32767\n6005 A%(0)=A%(0)+A%(0)+50\n6010 GOSUB 5000\n6020 RETURN\n'
    (work / 'wide.bas').write_text(template + wide + numbered)
    return len(cases)


if __name__ == '__main__':
    replay(Module('crisp.hex', ROOT / 'c/core/hex.c', FIXTURES, 'CrispHex.def',
                  'hex_adapter.c', 'hex_adapter.c', b'cl_hex_decode', b'cl_hex_decode',
                  b'HEX OK'), prepare_sources, __file__)
