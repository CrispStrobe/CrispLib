#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the standalone Pascal and C-backed hexadecimal encoder on ACK targets."""
from ack_array_replay import Module, ROOT, replay
from hex_vectors import prepare_ack_sources, vectors

FIXTURES = ROOT / 'tests/hex_encode-ack'


def prepare_sources(work):
    return prepare_ack_sources(work, FIXTURES, vectors('hex_encode.tsv'))


if __name__ == '__main__':
    replay(Module('crisp.hex_encode', ROOT / 'c/core/hex_encode.c', FIXTURES, 'CrispHexEnc.def',
                  'hexencode_adapter.c', 'hexencode_adapter.c', b'cl_hex_encode', b'cl_hex_encode',
                  b'HEX ENCODE OK'), prepare_sources, __file__)
