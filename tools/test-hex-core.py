#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check the C ABI, all two-byte inputs, partial aliases and a five-module caller."""
import binascii
import csv
import ctypes as ct
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success


SOURCE = ROOT / 'c/core/hex.c'
FIXTURE = ROOT / 'tests/hex-c/check.c'
BYTE = ct.c_ubyte
BYTE_PTR = ct.POINTER(BYTE)
SIZE = ct.c_size_t


def address(array, offset):
    return ct.cast(ct.byref(array, offset), BYTE_PTR)


def check_call(decode, raw, capacity, status, expected):
    source = (BYTE * len(raw)).from_buffer_copy(raw)
    output = (BYTE * (capacity + 2))(*([0x5a] * (capacity + 2)))
    written = SIZE(99)
    actual = decode(source, len(raw), address(output, 1), capacity, ct.byref(written))
    want = b'Z' + expected + b'Z' * (capacity - len(expected) + 1)
    if (actual, written.value, bytes(output), bytes(source)) != (status, len(expected), want, raw):
        raise ValueError(f'bad bounded decode of {raw!r}, capacity {capacity}')


def check_placement(decode):
    # Vary both starts in one array, including adjacent and excess-capacity cases.
    for start in range(10):
        for dest in range(13):
            data = bytearray(b'.' * 20)
            data[start:start + 6] = b'005aFf'
            memory = (BYTE * len(data)).from_buffer_copy(data)
            written = SIZE(99)
            overlap = start != dest and dest < start + 6 and start < dest + 3
            actual = decode(address(memory, start), 6, address(memory, dest), 8, ct.byref(written))
            if not overlap:
                data[dest:dest + 3] = b'\x00Z\xff'
            if (actual, written.value, bytes(memory)) != (int(overlap), 0 if overlap else 3, data):
                raise ValueError(f'incorrect overlap handling for {start}, {dest}')


def main():
    cc = [os.environ.get('CC', 'clang'), '-pedantic-errors', '-Wall', '-Wextra',
          '-Werror', '-I', str(ROOT / 'include')]
    with tempfile.TemporaryDirectory() as tmp:
        exe = Path(tmp) / 'program'
        other = [ROOT / 'c/core' / (name + '.c') for name in ('crc16', 'search', 'sort', 'prng')]
        for dialect in ('c89', 'c99', 'c11'):
            flags = [*cc, '-std=' + dialect, SOURCE]
            for fixture, deps in ((FIXTURE, []), (FIXTURE.with_name('combined.c'), other)):
                subprocess.run([*flags, fixture, *deps, '-o', exe], check=True)
                subprocess.run([exe], check=True)
        lib = Path(tmp) / 'hex.so'
        subprocess.run([*cc, '-std=c89', '-O2', '-shared', '-fPIC', SOURCE, '-o', lib], check=True)
        provider = ct.CDLL(str(lib))
        decode = provider.cl_hex_decode
        decode.argtypes = [BYTE_PTR, SIZE, BYTE_PTR, SIZE, ct.POINTER(SIZE)]
        decode.restype = ct.c_int
        pair = provider.cl_hex_pair
        pair.argtypes = [ct.c_int, ct.c_int]
        pair.restype = ct.c_int
        with (ROOT / 'tests/vectors/hex.tsv').open() as f:
            for row in csv.DictReader(f, delimiter='\t'):
                check_call(decode, bytes.fromhex(row['source_hex']), int(row['capacity']),
                           int(row['status']), bytes.fromhex(row['output_hex']))
        for high in range(256):
            for low in range(256):
                raw = bytes([high, low])
                try:
                    expected = binascii.unhexlify(raw)
                except binascii.Error:
                    expected = b''
                if pair(high, low) != (expected[0] if expected else -1):
                    raise ValueError(f'incorrect scalar decoder for {raw!r}')
                check_call(decode, raw, 1, 0 if expected else 1, expected)
        check_placement(decode)
        for length in (32766, 65534, 65536):
            check_call(decode, b'F0' * (length // 2), length // 2, 0, b'\xf0' * (length // 2))
    success('crisp.hex', 'c', SOURCE, FIXTURE, __file__)
    print('65,536 byte pairs, 130 buffer placements, long inputs and five-module C callers passed')


if __name__ == '__main__':
    main()
