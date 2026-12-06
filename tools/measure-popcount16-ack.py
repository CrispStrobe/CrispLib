#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('popcount16', ROOT / 'tests/popcount16-c/size.c', b'00', b'16',
                    missing_symbol=b'crisp_popcount16')
