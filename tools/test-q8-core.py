#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise the C provider, the shared vectors and every ordered operand pair."""
import csv
import ctypes
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success


SOURCE = ROOT / 'c/core/q8.c'
FIXTURE = ROOT / 'tests/q8-c/check.c'


def check_vectors(library):
    multiply = ctypes.CDLL(str(library)).cl_q8_mul_sat
    multiply.argtypes = [ctypes.c_int16, ctypes.c_int16]
    multiply.restype = ctypes.c_int16
    with (ROOT / 'tests/vectors/q8.tsv').open() as stream:
        for row in csv.DictReader(stream, delimiter='\t'):
            a, b, expected = (int(row[k]) for k in ('a', 'b', 'expected'))
            if multiply(a, b) != expected:
                raise ValueError(f'Shared vector failed for {a}, {b}: expected {expected}')


def main():
    compiler = os.environ.get('CC', 'clang')
    flags = [compiler, '-pedantic-errors', '-Wall', '-Wextra', '-Werror', '-I', ROOT / 'include']
    other = [ROOT / f'c/core/{name}.c' for name in ('crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini')]
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        exe, obj = work / 'check', work / 'q8.o'
        for standard in ('c89', 'c99', 'c11'):
            for fixture, deps in [(FIXTURE, []), (FIXTURE.with_name('combined.c'), other)]:
                subprocess.run([*flags, '-std=' + standard, fixture, SOURCE, *deps, '-o', exe], check=True)
                subprocess.run([exe], check=True)
        subprocess.run([*flags, '-std=c89', '-O2', '-fPIC', '-ffreestanding',
                        '-c', SOURCE, '-o', obj], check=True)
        if subprocess.check_output(['nm', '-u', obj]).strip():
            raise ValueError('Unexpected external reference in host freestanding object')
        library = work / 'q8.so'
        subprocess.run([compiler, '-shared', obj, '-o', library], check=True)
        check_vectors(library)
        subprocess.run([*flags, '-std=c99', '-O2', FIXTURE.with_name('domain.c'), obj, '-o', exe], check=True)
        subprocess.run([exe], check=True)
    success('crisp.q8', 'c', SOURCE, FIXTURE, __file__)


if __name__ == '__main__':
    main()
