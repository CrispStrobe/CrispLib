#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('isqrt', ROOT / 'tests/isqrt-c/size.c', b'000', b'181',
                    missing_symbol=b'cl_isqrt')
