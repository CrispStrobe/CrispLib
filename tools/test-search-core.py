#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build the C API and compare its results with Python's bisect_left."""
from bisect import bisect_left
import csv
import ctypes as ct
import itertools
import os
from pathlib import Path
import random
import subprocess
import tempfile

from catalog_evidence import success

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "c/core/search.c"
FIXTURE = ROOT / "tests/search-c/check.c"
I16, SIZE, U8 = ct.c_int16, ct.c_size_t, ct.c_uint8


def build(*args):
    subprocess.run([os.environ.get('CC', 'clang'), '-pedantic-errors', '-Wall',
                    '-Wextra', '-Werror', '-I', str(ROOT / 'include'), *args], check=True)


def check(library):
    fn = ct.CDLL(str(library)).cl_i16_lower_bound
    fn.argtypes = [ct.POINTER(I16), SIZE, I16, ct.POINTER(SIZE), ct.POINTER(U8)]
    fn.restype = ct.c_int
    calls = 0

    def verify(values, keys, known=None):
        nonlocal calls
        storage = (I16 * len(values))(*values)
        for key in keys:
            pos, found = SIZE(-1), U8(99)
            rc = fn(storage, len(values), key, ct.byref(pos), ct.byref(found))
            index = bisect_left(values, key)
            want = (index, int(index < len(values) and values[index] == key))
            if (known is not None and want != known) or (rc, pos.value, found.value) != (0, *want):
                raise ValueError(f"search mismatch for key={key}, length={len(values)}")
            calls += 1

    with (ROOT / 'tests/vectors/search.tsv').open() as src:
        for row in csv.DictReader(src, delimiter='\t'):
            values = [int(n) for n in row['values'].split(',') if n]
            verify(values, [int(row['key'])], (int(row['position']), int(row['found'])))
    for length in range(7):
        for values in itertools.combinations_with_replacement((-32768, -1, 0, 1, 32767), length):
            verify(values, (-32768, -32767, -2, -1, 0, 1, 2, 32766, 32767))
    rng = random.Random(895)
    values = sorted(rng.randrange(-32768, 32768) for _ in range(1024))
    verify(values, range(-32768, 32768))
    # Exercise positions beyond the 16-bit range of individual elements.
    verify([-7] * 65536 + [9], (-8, -7, 0, 9, 10))
    return calls


def main():
    with tempfile.TemporaryDirectory() as tmp:
        dest = Path(tmp)
        for dialect in ('c89', 'c99', 'c11'):
            exe = dest / dialect
            build('-std=' + dialect, SOURCE, FIXTURE, '-o', exe)
            subprocess.run([exe], check=True)
        library = dest / 'search.so'
        build('-std=c89', '-fPIC', '-shared', SOURCE, '-o', library)
        count = check(library)
    success('crisp.search', 'c', SOURCE, FIXTURE, __file__)
    print(f'C89/C99/C11 passed, {count} signed lower bounds matched bisect_left')


if __name__ == '__main__':
    main()
