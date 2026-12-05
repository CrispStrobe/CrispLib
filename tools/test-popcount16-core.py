#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise the full domain and a CRC-16 caller in each host C dialect."""
import os
from pathlib import Path
import subprocess
import tempfile
from catalog_evidence import ROOT, success


def main():
    source = ROOT / 'c/core/popcount16.c'
    fixture = ROOT / 'tests/popcount16-c/check.c'
    with tempfile.TemporaryDirectory() as temporary:
        binary = Path(temporary) / 'probe'
        for dialect in ('c89', 'c99', 'c11'):
            flags = [os.environ.get('CC', 'cc'), '-std=' + dialect, '-pedantic-errors',
                     '-Wall', '-Wextra', '-Werror', '-I', ROOT / 'include']
            for sources in ([fixture], [fixture.with_name('combined.c'), ROOT / 'c/core/crc16.c']):
                subprocess.run([*flags, source, *sources, '-o', binary], check=True)
                subprocess.run([binary], check=True)
            print(f'{dialect}: all 65,536 words, invalid operands and CRC-16 composition passed')
    success('crisp.popcount16', 'c', source, fixture, __file__)


if __name__ == '__main__':
    main()
