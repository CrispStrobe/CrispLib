#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('crc8', ROOT / 'tests/crc8-ack/size.c', b'0', b'7', missing_symbol=b'crisp_crc8_update')
