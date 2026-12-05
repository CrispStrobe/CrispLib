#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('bcd_decode', ROOT / 'tests/bcd_decode-c/size.c', b'00', b'59',
                    missing_symbol=b'crisp_bcd_decode')
