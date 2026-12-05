#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the standalone Pascal and C-backed Base64 decoder on ACK targets."""
from ack_array_replay import Module, ROOT, replay
from hex_vectors import prepare_ack_sources, vectors

FIXTURES = ROOT / 'tests/base64-ack'


def prepare_sources(work):
    return prepare_ack_sources(work, FIXTURES, vectors('base64.tsv'))


if __name__ == '__main__':
    replay(Module('crisp.base64', ROOT / 'c/core/base64.c', FIXTURES, 'CrispBase64.def',
                  'base64_adapter.c', 'base64_adapter.c', b'cl_base64_decode', b'cl_base64_decode',
                  b'BASE64 OK'), prepare_sources, __file__)
