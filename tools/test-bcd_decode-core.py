#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check the provider against an independently constructed decimal encoding table."""
import ctypes
import os
from pathlib import Path
import subprocess
import tempfile

from bcd_decode_vectors import cases
from catalog_evidence import ROOT, success


def main():
    source = ROOT / 'c/core/bcd_decode.c'
    fixture = ROOT / 'tests/bcd_decode-c/check.c'
    cc = [os.environ.get('CC', 'cc'), '-pedantic-errors', '-Wall', '-Wextra',
          '-Werror', '-I' + str(ROOT / 'include')]
    expected = {int(str(decimal), 16): decimal for decimal in range(100)}
    with tempfile.TemporaryDirectory() as directory:
        image = Path(directory) / 'check'
        for dialect in ('c89', 'c99', 'c11'):
            flags = [*cc, '-std=' + dialect]
            subprocess.run([*flags, fixture, source, '-o', image], check=True)
            subprocess.run([image], check=True)
            subprocess.run([*flags, fixture.with_name('combined.c'), source,
                            ROOT / 'c/core/sort.c', '-o', image], check=True)
            subprocess.run([image], check=True)
        library = image.with_suffix('.so')
        subprocess.run([*cc, '-std=c89', '-shared', '-fPIC', source, '-o', library], check=True)
        decode = ctypes.CDLL(str(library)).crisp_bcd_decode
        decode.argtypes = [ctypes.c_int]
        decode.restype = ctypes.c_int
        for value, result in cases():
            if decode(value) != result or result != expected.get(value, -1):
                raise ValueError(f'Shared vector failed at {value}')
        for value in range(-32768, 32768):
            if decode(value) != expected.get(value, -1):
                raise ValueError(f'Unexpected decimal result at {value}')
    success('crisp.bcd_decode', 'c', source, fixture, __file__)
    print('PASS 65,536 signed inputs including all 100 valid and 156 invalid bytes')


if __name__ == '__main__':
    main()
