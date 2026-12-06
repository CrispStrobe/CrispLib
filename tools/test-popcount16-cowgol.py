#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the shared popcount16 cases through Cowgol Cgen and direct EM bindings."""
from popcount16_vectors import cases
from cowgol_replay import CombinedFixture, Module, ROOT, replay

if __name__ == '__main__':
    probes = [f'Probe({a}, {b}, {expected});' for a, b, expected in cases()]
    probes.append('print("popcount16 OK"); print_nl();')
    composed = CombinedFixture(ROOT / 'tests/popcount16-cowgol/combined.cow', b'combined OK\n',
                               ((ROOT / 'c/core/prng.c', 'crisp/prng.h'),))
    replay(Module('crisp.popcount16', ROOT / 'c/core/popcount16.c', ROOT / 'tests/popcount16-cowgol/popcount16.cow',
                  'crisp/popcount16.h', 'crisp_popcount16', b'popcount16 OK\n', '\n'.join(probes)), __file__, combined=composed)
