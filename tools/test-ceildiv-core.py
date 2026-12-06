#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check the C provider against unbounded Python integer division."""
import ctypes
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success
from ceildiv_vectors import cases

core = ROOT / 'c/core/ceildiv.c'
fixture = ROOT / 'tests/ceildiv-c/check.c'


def probes():
    # Cover every numerator and every denominator, and each side of representative
    # exact multiples. Python can add n + d - 1 without overflowing a target int.
    yield from cases()
    for d in range(1, 32768):
        for n in {0, 1, d - 1, d, d + 1, (32767 // d) * d - 1,
                  (32767 // d) * d, 32767}:
            yield n, d, (n + d - 1) // d if 0 <= n <= 32767 else -1
    for n in range(32768):
        for d in (1, 2, 3, 7, 16, 127, 128, 255, 256, 32767):
            yield n, d, (n + d - 1) // d
    for invalid in (-2147483648, -65536, -1, 32768, 65536, 2147483647):
        yield invalid, 1, -1
        yield 0, invalid, -1


def main():
    with tempfile.TemporaryDirectory() as directory:
        image = Path(directory) / 'check'
        cc = [os.environ.get('CC', 'cc'), '-std=c89', '-O2', '-pedantic-errors', '-Wall', '-Wextra',
              '-Werror', '-I' + str(ROOT / 'include')]
        subprocess.run([*cc, fixture, core, '-o', image], check=True)
        subprocess.run([image], check=True)
        lib = image.with_suffix('.so')
        subprocess.run([*cc, '-shared', '-fPIC', core, '-o', lib], check=True)
        divide = ctypes.CDLL(str(lib)).cl_ceildiv
        divide.argtypes = [ctypes.c_int, ctypes.c_int]
        divide.restype = ctypes.c_int
        for count, (n, d, expected) in enumerate(probes(), 1):
            actual = divide(n, d)
            if actual != expected:
                raise AssertionError((n, d, actual, expected))
        print(f'{count} C89 checks passed')
    success('crisp.ceildiv', 'c', core, fixture, __file__)


if __name__ == '__main__':
    main()
