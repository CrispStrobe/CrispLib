#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the shared ceildiv cases through Cowgol Cgen and direct EM bindings."""
from ceildiv_vectors import cases
from cowgol_replay import CombinedFixture, Module, ROOT, replay

if __name__ == '__main__':
    probes = [f'Probe({a}, {b}, {expected});' for a, b, expected in cases()]
    probes.append('print("ceildiv OK"); print_nl();')
    composed = CombinedFixture(ROOT / 'tests/ceildiv-cowgol/combined.cow', b'combined OK\n',
                               ((ROOT / 'c/core/prng.c', 'crisp/prng.h'),))
    replay(Module('crisp.ceildiv', ROOT / 'c/core/ceildiv.c', ROOT / 'tests/ceildiv-cowgol/ceildiv.cow',
                  'crisp/ceildiv.h', 'cl_ceildiv', b'ceildiv OK\n', '\n'.join(probes)), __file__, combined=composed)
