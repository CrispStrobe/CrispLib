#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise canonical decoding, output preservation, aliasing and nine-module C applications."""
import base64
import binascii
import csv
import ctypes as ct
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success

SOURCE = ROOT / 'c/core/base64.c'
FIXTURE = ROOT / 'tests/base64-c/check.c'
BYTE = ct.c_ubyte
POINTER = ct.POINTER(BYTE)
SIZE = ct.c_size_t
ALPHABET = b'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'


def canonical(raw):
    try:
        decoded = base64.b64decode(raw, validate=True)
    except binascii.Error:
        return None
    # Python accepts nonzero discarded bits. Canonical input must round-trip.
    return decoded if base64.b64encode(decoded) == raw else None


def address(buf, offset=0):
    return ct.cast(ct.byref(buf, offset), POINTER)


def check_call(decode, raw, capacity, status, expected):
    src = (BYTE * len(raw)).from_buffer_copy(raw)
    dest = (BYTE * (capacity + 2))()
    ct.memset(dest, 0x5a, len(dest))
    written = SIZE(99)
    result = decode(src, len(src), address(dest, 1), capacity, ct.byref(written))
    after = b'Z' + expected + b'Z' * (capacity + 1 - len(expected))
    if (result, written.value, bytes(dest), bytes(src)) != (status, len(expected), after, raw):
        raise ValueError(f'Base64 failure for {raw[:32]!r} length {len(raw)}, capacity {capacity}')


def check_domain(decode):
    for length in (1, 2):
        for number in range(256 ** length):
            expected = number.to_bytes(length, 'big')
            check_call(decode, base64.b64encode(expected), length, 0, expected)
    # Exercise every possible unused-bit pattern in every final sextet.
    for char in ALPHABET:
        for raw in (b'/' + bytes([char]) + b'==', b'/+' + bytes([char]) + b'='):
            expected = canonical(raw)
            check_call(decode, raw, 2, int(expected is None), expected or b'')
    for value in range(256):
        for i in range(4):
            raw = b'A' * i + bytes([value]) + b'A' * (3 - i)
            expected = canonical(raw)
            check_call(decode, raw, 3, int(expected is None), expected or b'')
    for n in (0, 3, 47, 48, 49, 24573, 49149, 49152, 65536):
        data = bytes(range(256)) * (n // 256) + bytes(range(n % 256))
        check_call(decode, base64.b64encode(data), n, 0, data)


def check_placement(decode):
    for raw in (b'AP+A', b'AP+AZg==', b'AP+AZm8='):
        expected = canonical(raw)
        for source in range(11):
            for target in range(13):
                original = bytearray(b'.' * 24)
                original[source:source + len(raw)] = raw
                buf = (BYTE * len(original)).from_buffer_copy(original)
                written = SIZE(99)
                status = decode(address(buf, source), len(raw), address(buf, target), 12, ct.byref(written))
                overlap = target != source and target < source + len(raw) and source < target + len(expected)
                if not overlap:
                    original[target:target + len(expected)] = expected
                if (status, written.value, bytes(buf)) != (int(overlap), 0 if overlap else len(expected), original):
                    raise ValueError(f'Incorrect overlap handling at {source}, {target} for {raw!r}')


def main():
    compiler = os.environ.get('CC', 'clang')
    flags = [compiler, '-pedantic-errors', '-Wall', '-Wextra', '-Werror', '-I', ROOT / 'include']
    others = [ROOT / f'c/core/{n}.c' for n in ('crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini', 'q8')]
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp)
        exe, obj, library = work / 'check', work / 'base64.o', work / 'base64.so'
        for dialect in ('c89', 'c99', 'c11'):
            for fixture, deps in ((FIXTURE, []), (FIXTURE.with_name('combined.c'), others)):
                subprocess.run([*flags, '-std=' + dialect, fixture, SOURCE, *deps, '-o', exe], check=True)
                subprocess.run([exe], check=True)
        subprocess.run([*flags, '-std=c89', '-O2', '-ffreestanding', '-fPIC', '-c', SOURCE, '-o', obj], check=True)
        if subprocess.check_output(['nm', '-u', obj]).strip():
            raise ValueError('Unexpected external reference in freestanding host provider')
        subprocess.run([compiler, '-shared', obj, '-o', library], check=True)
        decode = ct.CDLL(str(library)).cl_base64_decode
        decode.argtypes = [POINTER, SIZE, POINTER, SIZE, ct.POINTER(SIZE)]
        decode.restype = ct.c_int
        with (ROOT / 'tests/vectors/base64.tsv').open() as stream:
            for row in csv.DictReader(stream, delimiter='\t'):
                raw, capacity = bytes.fromhex(row['source_hex']), int(row['capacity'])
                expected = canonical(raw)
                status = 1 if expected is None else 2 if len(expected) > capacity else 0
                data = expected if status == 0 else b''
                if (status, data) != (int(row['status']), bytes.fromhex(row['output_hex'])):
                    raise ValueError(f"Incorrect shared vector: {row['name']}")
                check_call(decode, raw, capacity, status, data)
        check_domain(decode)
        check_placement(decode)
    success('crisp.base64', 'c', SOURCE, FIXTURE, __file__)
    print('Checked all one- and two-byte payloads, all input octets in each position and 429 buffer placements')


if __name__ == '__main__':
    main()
