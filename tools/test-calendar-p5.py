#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compile and run the standalone Gregorian provider and an edited caller in Pascal-P5."""
from calendar_vectors import date_cases
from catalog_evidence import ROOT
from p5_replay import replay


def programs():
    provider = (ROOT / 'pascal/core/calendar.p.inc').read_text()
    header = 'program dates(output);\n' + provider + '\nbegin\n'
    rows = date_cases()
    calls = ''.join(f'  writeln(cldatevalid({y}, {m}, {d}):1);\n' for y, m, d, _ in rows)
    yield 'dates-table', header + calls + 'end.\n', ''.join(f'{v}\n' for _, _, _, v in rows)
    for year, expected in ((1900, 0), (2000, 1)):
        yield f'leap-{year}', header + f'  writeln(cldatevalid({year}, 2, 29):1)\nend.\n', f'{expected}\n'


if __name__ == '__main__':
    replay(programs)
