#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compile the standalone square root with Pascal-P5 and replay an edited caller."""
from catalog_evidence import ROOT
from isqrt_vectors import cases
from p5_replay import replay


def programs():
    provider = (ROOT / 'pascal/core/isqrt.p.inc').read_text()
    header = 'program roots(output);\n' + provider + '\nbegin\n'
    rows = [*cases(), (32768, -1), (65537, -1)]
    calls = ''.join(f'  writeln(clisqrt({value}):1);\n' for value, _ in rows)
    yield 'roots-table', header + calls + 'end.\n', ''.join(f'{root}\n' for _, root in rows)
    for value, root in ((32760, 180), (32761, 181)):
        yield f'root-{value}', header + f'  writeln(clisqrt({value}):1)\nend.\n', f'{root}\n'


if __name__ == '__main__':
    replay(programs)
