#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('base64_encode', ROOT / 'tests/base64_encode-ack/size.c', b'0', b'4',
                    missing_symbol=b'cl_base64_encode',
                    companion=('base64', ROOT / 'tests/base64-ack/size.c', b'2'))
