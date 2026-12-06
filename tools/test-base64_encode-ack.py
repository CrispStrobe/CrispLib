#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the standalone Pascal and C-backed Base64 encoder on ACK targets."""
from ack_array_replay import Module, ROOT, replay
from hex_vectors import prepare_ack_sources, vectors

FIXTURES = ROOT / 'tests/base64_encode-ack'


def prepare_sources(work):
    return prepare_ack_sources(work, FIXTURES, vectors('base64_encode.tsv'))


if __name__ == '__main__':
    replay(Module('crisp.base64_encode', ROOT / 'c/core/base64_encode.c', FIXTURES, 'CrispB64Enc.def',
                  'base64encode_adapter.c', 'base64encode_adapter.c', b'cl_base64_encode', b'cl_base64_encode',
                  b'BASE64 ENCODE OK'), prepare_sources, __file__)
