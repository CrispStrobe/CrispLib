#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('base64', ROOT / 'tests/base64-ack/size.c', b'0', b'2', missing_symbol=b'cl_base64_decode')
