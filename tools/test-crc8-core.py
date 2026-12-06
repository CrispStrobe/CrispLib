#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check every CRC-8 transition against polynomial long division over GF(2)."""
import csv
import ctypes
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success

SOURCE = ROOT / 'c/core/crc8.c'
FIXTURE = ROOT / 'tests/crc8-c/check.c'


def remainder(state, octet):
    dividend = (state ^ octet) << 8
    while dividend.bit_length() > 8:
        dividend ^= 0x107 << (dividend.bit_length() - 9)
    return dividend


def main():
    cc = os.environ.get('CC', 'clang')
    flags = [cc, '-pedantic-errors', '-Wall', '-Wextra', '-Werror', '-I', ROOT / 'include']
    companions = [ROOT / f'c/core/{m}.c' for m in
                  ('crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini', 'q8', 'base64')]
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        for standard in ('c89', 'c99', 'c11'):
            for fixture, deps in ((FIXTURE, []), (FIXTURE.with_name('combined.c'), companions)):
                subprocess.run([*flags, '-std=' + standard, fixture, SOURCE, *deps,
                                '-o', work / 'check'], check=True)
                subprocess.run([work / 'check'], check=True)
        obj = work / 'crc8.o'
        subprocess.run([*flags, '-std=c89', '-O2', '-ffreestanding', '-fPIC', '-c', SOURCE,
                        '-o', obj], check=True)
        if subprocess.check_output(['nm', '-u', obj]).strip():
            raise ValueError('Unexpected external reference in freestanding provider')
        lib = work / 'crc8.so'
        subprocess.run([cc, '-shared', obj, '-o', lib], check=True)
        update = ctypes.CDLL(str(lib)).crisp_crc8_update
        update.argtypes = [ctypes.c_int, ctypes.c_int]
        update.restype = ctypes.c_int
        with (ROOT / 'tests/vectors/crc8.tsv').open() as vectors:
            for row in csv.DictReader(vectors, delimiter='\t'):
                a, b, expected = (int(row[key]) for key in ('state', 'octet', 'expected'))
                if update(a, b) != expected:
                    raise ValueError(f'Shared vector failed for {a}, {b}')
        for state in range(256):
            for octet in range(256):
                if update(state, octet) != remainder(state, octet):
                    raise ValueError(f'Incorrect transition for state {state}, octet {octet}')
    print('65,536 valid CRC-8 transitions matched polynomial long division')
    success('crisp.crc8', 'c', SOURCE, FIXTURE, __file__)


if __name__ == '__main__':
    main()
