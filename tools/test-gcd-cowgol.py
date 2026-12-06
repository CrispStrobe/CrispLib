#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the shared gcd cases through Cowgol Cgen and direct EM bindings."""
from gcd_vectors import gcd_cases
from cowgol_replay import CombinedFixture, Module, ROOT, replay

if __name__ == '__main__':
    probes = [f'Probe({a}, {b}, {expected});' for a, b, expected in gcd_cases()]
    probes.append('print("gcd OK"); print_nl();')
    composed = CombinedFixture(ROOT / 'tests/gcd-cowgol/combined.cow', b'combined OK\n',
                               ((ROOT / 'c/core/prng.c', 'crisp/prng.h'),))
    replay(Module('crisp.gcd', ROOT / 'c/core/gcd.c', ROOT / 'tests/gcd-cowgol/gcd.cow',
                  'crisp/gcd.h', 'crisp_gcd', b'gcd OK\n', '\n'.join(probes)), __file__, combined=composed)
