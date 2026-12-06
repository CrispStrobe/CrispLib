#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run shared cases and an edited allocation example through Pascal-P5."""
from catalog_evidence import ROOT
from ceildiv_vectors import cases
from p5_replay import replay


def programs():
    provider = (ROOT / 'pascal/core/ceildiv.p.inc').read_text()
    header = 'program blocks(output);\n' + provider + '\nbegin\n'
    rows = [*cases(), (32768, 1, -1), (0, 32768, -1)]
    calls = ''.join(f'  writeln(clceildiv({n},{d}):1);\n' for n, d, _ in rows)
    yield 'table', header + calls + 'end.\n', ''.join(f'{result}\n' for _, _, result in rows)
    for n, expected in ((32767, 256), (32640, 255)):
        yield f'blocks-{n}', header + f'  writeln(clceildiv({n},128):1)\nend.\n', f'{expected}\n'


if __name__ == '__main__':
    replay(programs)
