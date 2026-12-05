#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check the integer GCD provider against Python's independent math.gcd."""
import itertools
import math
import os
from pathlib import Path
import random
import subprocess
import tempfile

from catalog_evidence import ROOT, success
from gcd_vectors import gcd_cases

source = ROOT / 'c/core/gcd.c'
fixture = ROOT / 'tests/gcd-c/check.c'


def cases():
    for a, b, expected in gcd_cases():
        assert expected == (math.gcd(a, b) if min(a, b) >= 0 else -1)
        yield a, b, expected
    rng = random.Random(20261205)
    pairs = itertools.chain(itertools.product(range(256), repeat=2),
                            itertools.product(range(32768), (0, 30030, 32767)),
                            ((rng.randrange(32768), rng.randrange(32768)) for _ in range(10000)))
    for a, b in pairs:
        yield a, b, math.gcd(a, b)


def main():
    data = ''.join(f'{a} {b} {g}\n' for a, b, g in cases())
    cc = [os.environ.get('CC', 'cc'), '-pedantic-errors', '-Wall', '-Wextra', '-Werror',
          '-I', ROOT / 'include']
    with tempfile.TemporaryDirectory() as directory:
        program = Path(directory) / 'check'
        for dialect in ('c89', 'c99', 'c11'):
            options = [*cc, '-std=' + dialect, source]
            subprocess.run([*options, fixture, '-o', program], check=True)
            subprocess.run([program], input=data, text=True, check=True)
            subprocess.run([*options, fixture.with_name('combined.c'), ROOT / 'c/core/prng.c',
                            '-o', program], check=True)
            subprocess.run([program], check=True)
    print(f'{data.count(chr(10)):,} cases matched in each of C89, C99 and C11')
    success('crisp.gcd', 'c', source, fixture, __file__)


if __name__ == '__main__':
    main()
