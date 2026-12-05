#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Verify every signed 16-bit input and the complete nonzero-state cycle."""
import csv
import ctypes as ct
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success


SOURCE = ROOT / 'c/core/prng.c'
FIXTURE = ROOT / 'tests/prng-c/check.c'


def reference(state):
    return state * 171 % 30269 if 1 <= state <= 30268 else 0


def check_states(library):
    step = ct.CDLL(str(library)).cl_prng_next
    step.argtypes = [ct.c_int]
    step.restype = ct.c_int
    with (ROOT / 'tests/vectors/prng.tsv').open() as stream:
        for row in csv.DictReader(stream, delimiter='\t'):
            state, expected = int(row['state']), int(row['next'])
            if step(state) != expected or reference(state) != expected:
                raise ValueError(f'Invalid shared vector for state {state}')
    for state in range(-32768, 32768):
        if step(state) != reference(state):
            raise ValueError(f'Wrong transition at state {state}')

    visited = set()
    state = 1
    while state not in visited:
        if not 1 <= state <= 30268:
            raise ValueError(f'State outside valid domain: {state}')
        visited.add(state)
        state = step(state)
    if state != 1 or len(visited) != 30268:
        raise ValueError(f'Cycle repeats at {state} after {len(visited)} steps')


def main():
    cc = [os.environ.get('CC', 'clang'), '-pedantic-errors', '-Wall', '-Wextra',
          '-Werror', '-I', str(ROOT / 'include')]
    other_sources = [ROOT / 'c/core' / (name + '.c') for name in ('crc16', 'sort', 'search')]
    with tempfile.TemporaryDirectory() as tmp:
        exe = Path(tmp) / 'check'
        for dialect in ('c89', 'c99', 'c11'):
            flags = [*cc, '-std=' + dialect, SOURCE]
            for fixture, dependencies in [(FIXTURE, []), (FIXTURE.with_name('combined.c'), other_sources)]:
                subprocess.run([*flags, fixture, *dependencies, '-o', exe], check=True)
                subprocess.run([exe], check=True)
        library = Path(tmp) / 'prng.so'
        subprocess.run([*cc, '-std=c89', '-O2', '-fPIC', '-shared', SOURCE, '-o', library], check=True)
        check_states(library)
    success('crisp.prng', 'c', SOURCE, FIXTURE, __file__)
    print('65,536 inputs matched the integer oracle; one cycle visits all 30,268 valid states')


if __name__ == '__main__':
    main()
