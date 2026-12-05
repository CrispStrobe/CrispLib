#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('prng', ROOT / 'tests/prng-c/size.c', b'0001', b'7239')
