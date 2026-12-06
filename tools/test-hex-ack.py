#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the standalone Pascal and C-backed fixed-buffer decoder on ACK targets."""
from ack_array_replay import Module, ROOT, replay
from hex_vectors import prepare_ack_sources, vectors

FIXTURES = ROOT / 'tests/hex-ack'


def prepare_sources(work):
    return prepare_ack_sources(work, FIXTURES, vectors())


if __name__ == '__main__':
    replay(Module('crisp.hex', ROOT / 'c/core/hex.c', FIXTURES, 'CrispHex.def',
                  'hex_adapter.c', 'hex_adapter.c', b'cl_hex_decode', b'cl_hex_decode',
                  b'HEX OK'), prepare_sources, __file__)
