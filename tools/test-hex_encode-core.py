#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check lowercase hexadecimal emission against fixed vectors and the Python standard library."""
import csv
import ctypes as ct
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success

SOURCE = ROOT / 'c/core/hex_encode.c'
FIXTURE = ROOT / 'tests/hex_encode-c/check.c'
BYTE = ct.c_ubyte
POINTER = ct.POINTER(BYTE)
SIZE = ct.c_size_t


def address(buf, offset):
    return ct.cast(ct.byref(buf, offset), POINTER)


def check_separate(encode, raw, capacity, status, expected):
    src = (BYTE * len(raw)).from_buffer_copy(raw)
    dest = (BYTE * (capacity + 2))()
    ct.memset(dest, 0x5a, len(dest))
    written = SIZE(99)
    result = encode(src, len(raw), address(dest, 1), capacity, ct.byref(written))
    after = b'Z' + expected + b'Z' * (capacity + 1 - len(expected))
    if (result, written.value, bytes(dest), bytes(src)) != (status, len(expected), after, raw):
        raise ValueError(f'incorrect encoding for {raw[:24]!r}, length {len(raw)}, capacity {capacity}')


def check_placements(encode):
    # Vary both start addresses, including identical, adjacent, both directions
    # of partial overlap, and overlap only with unused destination capacity.
    for length in range(1, 8):
        raw = bytes((0, 255, 128, 102, 23, 133, 5)[:length])
        expected = raw.hex().encode('ascii')
        for source in range(11):
            for target in range(13):
                before = bytearray(b'.' * 27)
                before[source:source + length] = raw
                buf = (BYTE * len(before)).from_buffer_copy(before)
                written = SIZE(99)
                result = encode(address(buf, source), length, address(buf, target), 14, ct.byref(written))
                overlap = source != target and target < source + length and source < target + len(expected)
                if not overlap:
                    before[target:target + len(expected)] = expected
                if (result, written.value, bytes(buf)) != (int(overlap), 0 if overlap else len(expected), before):
                    raise ValueError(f'incorrect overlap handling for length {length} at {source}, {target}')


def check_16bit_counts(compiler, flags, work):
    # Use real buffers at the arithmetic limit. A complete EM22 program
    # cannot also hold a 65,534-byte destination in its 64 KiB address space.
    narrow_header = work / 'crisp/types.h'
    narrow_header.parent.mkdir()
    header = (ROOT / 'include/crisp/types.h').read_text()
    declaration = 'typedef size_t cl_size;'
    if header.count(declaration) != 1:
        raise ValueError('cannot construct the 16-bit count probe')
    narrow_header.write_text(header.replace(declaration, 'typedef cl_u16 cl_size;'))
    library = work / 'encoder16.so'
    subprocess.run([compiler, '-I', work, *flags[1:], '-std=c89', '-O2', '-fPIC', '-shared',
                    SOURCE, '-o', library], check=True)
    encode = ct.CDLL(str(library)).cl_hex_encode
    count_type = ct.c_uint16
    encode.argtypes = [POINTER, count_type, POINTER, count_type, ct.POINTER(count_type)]
    encode.restype = ct.c_int
    for length in (32767, 32768):
        raw = bytes(i % 256 for i in range(length))
        before = raw + b'Z' * (65536 - length)
        data = (BYTE * len(before)).from_buffer_copy(before)
        written = count_type(99)
        result = encode(data, length, data, 65535, ct.byref(written))
        expected = (0, 65534, raw.hex().encode('ascii') + b'ZZ') if length == 32767 else (2, 0, before)
        if (result, written.value, bytes(data)) != expected:
            raise ValueError(f'incorrect 16-bit encoding boundary for {length} bytes')


def main():
    compiler = os.environ.get('CC', 'clang')
    flags = [compiler, '-Wall', '-Wextra', '-Werror', '-pedantic-errors', '-I', ROOT / 'include']
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        exe, obj, library = work / 'test', work / 'encoder.o', work / 'encoder.so'
        dependencies = [ROOT / 'c/core' / (name + '.c') for name in (
            'crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini', 'q8', 'base64', 'base64_encode')]
        programs = [(FIXTURE, [SOURCE]), (FIXTURE.with_name('combined.c'), [SOURCE, *dependencies])]
        for dialect in ('c89', 'c99', 'c11'):
            for fixture, sources in programs:
                subprocess.run([*flags, '-std=' + dialect, fixture, *sources, '-o', exe], check=True)
                subprocess.run([exe], check=True)
        subprocess.run([*flags, '-std=c89', '-O2', '-fPIC', '-ffreestanding', '-c', SOURCE, '-o', obj], check=True)
        if subprocess.check_output(['nm', '-u', obj]).strip():
            raise ValueError('unexpected undefined symbol in freestanding encoder')
        subprocess.run([compiler, '-shared', obj, '-o', library], check=True)
        encode = ct.CDLL(str(library)).cl_hex_encode
        encode.argtypes = [POINTER, SIZE, POINTER, SIZE, ct.POINTER(SIZE)]
        encode.restype = ct.c_int
        with (ROOT / 'tests/vectors/hex_encode.tsv').open() as stream:
            for row in csv.DictReader(stream, delimiter='\t'):
                raw, capacity = bytes.fromhex(row['source_hex']), int(row['capacity'])
                expected = raw.hex().encode('ascii')
                status = 2 if len(expected) > capacity else 0
                expected = b'' if status else expected
                if (status, expected) != (int(row['status']), bytes.fromhex(row['output_hex'])):
                    raise ValueError(f"incorrect shared vector {row['name']}")
                check_separate(encode, raw, capacity, status, expected)
        for length in (1, 2):
            for number in range(256 ** length):
                raw = number.to_bytes(length, 'big')
                check_separate(encode, raw, 4, 0, raw.hex().encode('ascii'))
        for length in (0, 3, 4, 47, 48, 49, 32766, 32767, 32768, 65535, 65536):
            raw = bytes(range(256)) * (length // 256) + bytes(range(length % 256))
            expected = raw.hex().encode('ascii')
            check_separate(encode, raw, len(expected), 0, expected)
            if expected:
                check_separate(encode, raw, len(expected) - 1, 2, b'')
        check_placements(encode)
        check_16bit_counts(compiler, flags, work)
    success('crisp.hex_encode', 'c', SOURCE, FIXTURE, __file__)
    print('Passed shared vectors, 65,792 single bytes and ordered pairs, large buffers, and 1,001 buffer placements')


if __name__ == '__main__':
    main()
