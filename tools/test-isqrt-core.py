#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compare the C89 provider against Python's integer square root."""
from isqrt_vectors import cases

import ctypes
import math
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success

core = ROOT / 'c/core/isqrt.c'
fixture = ROOT / 'tests/isqrt-c/check.c'
with tempfile.TemporaryDirectory(prefix='crisplib-isqrt-') as directory:
    lib = Path(directory) / 'isqrt.so'
    app = Path(directory) / 'check'
    cc = [os.environ.get('CC', 'clang'), '-std=c89', '-pedantic-errors',
          '-Wall', '-Wextra', '-Werror', '-I' + str(ROOT / 'include')]
    subprocess.run([*cc, fixture, core, '-o', app], check=True)
    subprocess.run([app], check=True)
    subprocess.run([*cc, ROOT / 'tests/isqrt-c/combined.c', core,
                    ROOT / 'c/core/prng.c', '-o', app], check=True)
    subprocess.run([app], check=True)
    subprocess.run([*cc, '-shared', '-fPIC', core, '-o', lib], check=True)
    isqrt = ctypes.CDLL(str(lib)).cl_isqrt
    isqrt.argtypes = [ctypes.c_int]
    isqrt.restype = ctypes.c_int
    for n, expected in cases():
        if isqrt(n) != expected:
            raise AssertionError((n, isqrt(n), expected))
    for n in range(-32768, 32768):
        expected = math.isqrt(n) if n >= 0 else -1
        if isqrt(n) != expected:
            raise AssertionError((n, isqrt(n), expected))
    for n in (32768, 65536, 65537, 2147483647, -2147483648):
        if isqrt(n) != -1:
            raise AssertionError(n)
print('C89: all 65,536 signed 16-bit inputs and five wide integers passed')
success('crisp.isqrt', 'c', core, fixture, __file__)
