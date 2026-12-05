#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('hex_encode', ROOT / 'tests/hex_encode-ack/size.c', b'0', b'4',
                    missing_symbol=b'cl_hex_encode',
                    companion=('hex', ROOT / 'tests/hex_encode-ack/size_decode.c', b'2'))
