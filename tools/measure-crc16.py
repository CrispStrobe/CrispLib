#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Measure the same hosted Linux executable with and without the CRC byte call."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
CC = os.environ.get("CC", "clang")


def output(*args):
    return subprocess.check_output(args, text=True)


def build(directory, enabled):
    binary = directory / ("crc16" if enabled else "baseline")
    subprocess.run([CC, "-std=c89", "-pedantic-errors", "-Oz", "-ffunction-sections",
                    "-fdata-sections", "-Wl,--gc-sections", "-I", str(ROOT / "include"),
                    *(["-DWITH_CRC"] if enabled else []), str(ROOT / "tests/size/main.c"),
                    str(ROOT / "c/core/crc16.c"), "-o", str(binary)], check=True)
    symbols = {line.split()[-1] for line in output("nm", binary).splitlines() if line.split()}
    present = symbols.intersection({"cl_crc16", "cl_crc16_byte", "cl_crc16_update"})
    if present != ({"cl_crc16_byte"} if enabled else set()):
        raise ValueError(f"Unexpected linked symbols {present}")
    actual = subprocess.run([binary, "1"]).returncode
    if actual != (130 if enabled else 49):
        raise ValueError(f"Unexpected process result {actual}")
    text, data, bss = map(int, output("size", binary).splitlines()[-1].split()[:3])
    return dict(text=text, data=data, bss=bss, file=binary.stat().st_size)


with tempfile.TemporaryDirectory() as tmp:
    baseline, crc = (build(Path(tmp), enabled) for enabled in (False, True))
    print(json.dumps(dict(compiler=output(CC, "--version").splitlines()[0],
                          baseline=baseline, crc=crc,
                          delta={key: crc[key] - baseline[key] for key in crc}), indent=2))
