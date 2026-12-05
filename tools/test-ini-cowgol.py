#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the bounded INI lookup and seven-module application in Cowgol."""
from cowgol_replay import CombinedFixture, Module, ROOT, replay
from ini_vectors import statements


if __name__ == '__main__':
    fixtures = ROOT / 'tests/ini-cowgol'
    cases = statements(0, lambda i, b: f'text[{i}] := {b};',
                       lambda n, c, f, e: f'Probe({n}, {c}, {f}, {e});')
    if not cases:
        raise ValueError('INI lookup vectors are missing')
    cases += '\nprint("ini OK"); print_nl();'
    combined = CombinedFixture(fixtures / 'combined.cow', b'combined OK\n',
                               tuple((ROOT / f'c/core/{name}.c', f'crisp/{name}.h')
                                     for name in ('crc16', 'search', 'sort', 'prng', 'hex', 'json')))
    replay(Module('crisp.ini', ROOT / 'c/core/ini.c', fixtures / 'ini.cow',
                  'crisp/ini.h', 'cl_ini_field', b'ini OK\n', cases),
           __file__, combined=combined)
