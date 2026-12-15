#!/usr/bin/env python3
"""Compact Cgen output for the STC89 code and workspace limits."""
# SPDX-License-Identifier: MIT
from pathlib import Path
import re
import sys

source = Path(sys.argv[1]).read_text()
# Preserve Cgen's byte offsets while using SDCC's pointer-sized integers.
source = source.replace("typedef uint64_t i8;", "typedef uintptr_t i8;")
source = source.replace("ram[COWGOL_RAM_SIZE / 8]", "ram[COWGOL_RAM_SIZE / sizeof(i8)]")
source = re.sub(r"workspace\[(0x[0-9a-fA-F]+)\]",
                r"workspace[\1 * 8 / sizeof(i8)]", source)
source = re.sub(r"^void cowgol_bw_print_number\(int32_t value\)\n\{.*?^\}\n",
                "", source, flags=re.MULTILINE | re.DOTALL)
# Cgen emits two statements for a call through a known function address.
direct_call = re.compile(
    r"(?m)^[ \t]*i8 (v\d+) = \(i8\)\(intptr_t\)\((f\w+)\);\n+"
    r"[ \t]*\(\(void\(\*\)\(void\)\)\(intptr_t\)\1\)\(\);")
source = direct_call.sub(r"    \2();", source)
# The other cast temporaries are single-use pointers into the static arena.
pointer_use = re.compile(
    r"(?m)^[ \t]*i8 (v\d+) = \(i8\)(?:\(intptr_t\))?\(ws\+(\d+)\);\n"
    r"([^\n]*?)\(intptr_t\)\1\b([^\n]*)")
source = pointer_use.sub(r"\3(ws+\2)\4", source)
Path(sys.argv[2]).write_text(source)
