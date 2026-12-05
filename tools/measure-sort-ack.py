#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
from ack_archive_size import ROOT, measure_targets

if __name__ == '__main__':
    measure_targets('sort', ROOT / 'tests/sort-ack/size.c',
                    b'002a7fff00008000ffff7ffffff9', b'002a8000ffff00007fff7ffffff9')
