#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('ini', ROOT / 'tests/ini-ack/size.c', b'0', b'7')
