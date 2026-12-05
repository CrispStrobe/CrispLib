#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compile and run the public C API, then check chunking against an independent oracle."""
import binascii
import csv
import ctypes
import json
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import success

ROOT = Path(__file__).resolve().parents[1]
CC = os.environ.get("CC", "clang")
U8, U16 = ctypes.c_ubyte, ctypes.c_uint16


def build(*args):
    subprocess.run([CC, "-Wall", "-Wextra", "-Werror", "-pedantic-errors",
                    "-I", str(ROOT / "include"), *map(str, args)], check=True)


def check_library(path):
    api = ctypes.CDLL(str(path))
    descriptor = json.loads((ROOT / "abi/modules/crc16.json").read_text())
    expected_contract = {
        "abiMajor": 1, "width": 16, "polynomial": 0x1021, "initial": 0xffff,
        "reflectInput": False, "reflectOutput": False, "xorOutput": 0,
        "check123456789": binascii.crc_hqx(b"123456789", 0xffff),
        "symbols": {"byte": "cl_crc16_byte", "update": "cl_crc16_update", "buffer": "cl_crc16"},
        "status": {"ok": 0, "invalidArgument": 1}
    }
    for key, value in expected_contract.items():
        if value != descriptor[key]:
            raise ValueError(f"Descriptor {key} differs from the CRC-16 v1 contract")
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
