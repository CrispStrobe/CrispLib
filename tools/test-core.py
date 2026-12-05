#!/usr/bin/env python3
"""Compile and run the public C API, then check chunking against an independent oracle."""
import binascii
import csv
import ctypes
import os
from pathlib import Path
from catalog_evidence import success
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
CC = os.environ.get("CC", "clang")
U8, U16 = ctypes.c_ubyte, ctypes.c_uint16


def build(*args):
    subprocess.run([CC, "-Wall", "-Wextra", "-Werror", "-pedantic-errors",
                    "-I", str(ROOT / "include"), *map(str, args)], check=True)


def check_library(path):
    api = ctypes.CDLL(str(path))
    api.cl_crc16_byte.argtypes = [U16, U8]
    api.cl_crc16_byte.restype = U16
    api.cl_crc16_update.argtypes = [U16, ctypes.POINTER(U8), ctypes.c_size_t,
                                     ctypes.POINTER(U16)]
    api.cl_crc16_update.restype = ctypes.c_int

    def update(seed, data):
        result = U16()
        status = api.cl_crc16_update(seed, (U8 * len(data)).from_buffer_copy(data),
                                     len(data), ctypes.byref(result))
        if status != 0:
            raise ValueError(f"CRC update returned status {status}")
        return result.value

    with (ROOT / "tests/vectors/crc16.tsv").open() as source:
        for row in csv.DictReader(source, delimiter="\t"):
            data = bytes.fromhex(row["input_hex"])
            seed = int(row["seed_hex"], 16)
            expected = int(row["expected_hex"], 16)
            actual = seed
            for byte in data:
                actual = api.cl_crc16_byte(actual, byte)
            if actual != expected or binascii.crc_hqx(data, seed) != expected:
                raise ValueError(row["name"])
            for cut in range(len(data) + 1):
                if update(update(seed, data[:cut]), data[cut:]) != expected:
                    raise ValueError(f"{row['name']}: split at {cut}")
    for seed in range(65536):
        octet = seed & 255
        if api.cl_crc16_byte(seed, octet) != binascii.crc_hqx(bytes([octet]), seed):
            raise ValueError(f"Wrong CRC for state {seed}, byte {octet}")


def main():
    with tempfile.TemporaryDirectory() as out:
        dest = Path(out)
        source = ROOT / "c/core/crc16.c"
        for dialect in ("c89", "c99", "c11"):
            exe = dest / dialect
            build("-std=" + dialect, source, ROOT / "tests/c/crc16.c", "-o", exe)
            subprocess.run([exe], check=True)
        library = dest / "crc16.so"
        build("-std=c89", "-fPIC", "-shared", source, "-o", library)
        check_library(library)
    success("crisp.crc16", "c", source, ROOT / "tests/c/crc16.c", __file__)
    print("C89/C99/C11, argument errors, vectors, every split and all 65,536 states passed")


if __name__ == "__main__":
    main()
