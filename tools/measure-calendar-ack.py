#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('calendar', ROOT / 'tests/calendar-c/size.c', b'00', b'29')
