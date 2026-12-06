#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the shared isqrt cases through Cowgol Cgen and direct EM bindings."""
from isqrt_vectors import cases
from cowgol_replay import CombinedFixture, Module, ROOT, replay

if __name__ == '__main__':
    probes = [f'Probe({value}, {expected});' for value, expected in cases()]
    probes.append('print("isqrt OK"); print_nl();')
    composed = CombinedFixture(ROOT / 'tests/isqrt-cowgol/combined.cow', b'combined OK\n',
                               ((ROOT / 'c/core/prng.c', 'crisp/prng.h'),))
    replay(Module('crisp.isqrt', ROOT / 'c/core/isqrt.c', ROOT / 'tests/isqrt-cowgol/isqrt.cow',
                  'crisp/isqrt.h', 'cl_isqrt', b'isqrt OK\n', '\n'.join(probes)), __file__, combined=composed)
