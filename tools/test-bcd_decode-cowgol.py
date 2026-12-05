#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay the byte decoder through Cowgol Cgen and both direct EM interfaces."""
from bcd_decode_vectors import cases
from cowgol_replay import CombinedFixture, Module, ROOT, replay

if __name__ == '__main__':
    fixtures = ROOT / 'tests/bcd_decode-cowgol'
    probes = [f'Probe({value}, {expected});' for value, expected in cases()]
    probes.append('print("BCD OK"); print_nl();')
    combined = CombinedFixture(fixtures / 'combined.cow', b'combined OK\n',
                               ((ROOT / 'c/core/prng.c', 'crisp/prng.h'),))
    replay(Module('crisp.bcd_decode', ROOT / 'c/core/bcd_decode.c', fixtures / 'check.cow',
                  'crisp/bcd_decode.h', 'crisp_bcd_decode', b'BCD OK\n', '\n'.join(probes)),
           __file__, combined=combined)
