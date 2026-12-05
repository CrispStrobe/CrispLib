#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compare the compiled sort with Python sorted(), including every short subrange."""
import csv
import ctypes as ct
import itertools
import os
from pathlib import Path
import random
import subprocess
import tempfile

from catalog_evidence import ROOT, success

SOURCE = ROOT / 'c/core/sort.c'
FIXTURE = ROOT / 'tests/sort-c/check.c'


def main():
    cc = [os.environ.get('CC', 'clang'), '-pedantic-errors', '-Wall', '-Wextra',
          '-Werror', '-I', str(ROOT / 'include')]
    with tempfile.TemporaryDirectory() as tmp:
        exe = Path(tmp) / 'test'
        for standard in ('c89', 'c99', 'c11'):
            subprocess.run([*cc, '-std=' + standard, SOURCE, FIXTURE, '-o', exe], check=True)
            subprocess.run([exe], check=True)
            subprocess.run([*cc, '-std=' + standard, SOURCE, ROOT / 'c/core/search.c',
                            ROOT / 'c/core/crc16.c', FIXTURE.with_name('combined.c'), '-o', exe], check=True)
            subprocess.run([exe], check=True)
        lib = Path(tmp) / 'sort.so'
        subprocess.run([*cc, '-std=c89', '-O2', '-fPIC', '-shared', SOURCE, '-o', lib], check=True)
        sort = ct.CDLL(str(lib)).cl_sort_i16
        sort.argtypes = [ct.POINTER(ct.c_int16), ct.c_size_t, ct.c_size_t, ct.c_size_t]
        sort.restype = ct.c_int
        count = 0

        def check(values, first, limit, vector=None):
            nonlocal count
            expected = list(values[:first]) + sorted(values[first:limit]) + list(values[limit:])
            if vector is not None and expected != vector:
                raise ValueError('Shared sort vector disagrees with Python sorted()')
            buf = (ct.c_int16 * len(values))(*values)
            if sort(buf, len(values), first, limit) != 0 or list(buf) != expected:
                raise ValueError(f'Sort mismatch for {len(values)} elements, range [{first}, {limit})')
            count += 1

        with (ROOT / 'tests/vectors/sort.tsv').open() as src:
            for row in csv.DictReader(src, delimiter='\t'):
                values = [int(n) for n in row['values'].split(',') if n]
                expected = [int(n) for n in row['expected'].split(',') if n]
                check(values, int(row['first']), int(row['limit']), expected)
        for length in range(7):
            for values in itertools.product((-32768, 0, 32767), repeat=length):
                for first in range(length + 1):
                    for limit in range(first, length + 1):
                        check(values, first, limit)
        rng = random.Random(193)
        largest = [rng.randrange(-32768, 32768) for _ in range(32767)]
        for values in (largest, sorted(largest), sorted(largest, reverse=True)):
            check(values, 0, len(values))
            check(values, 255, 32256)
    print(f'{count} range sorts matched Python sorted(); C89, C99 and C11 passed')
    success('crisp.sort', 'c', SOURCE, FIXTURE, __file__)


if __name__ == '__main__':
    main()
