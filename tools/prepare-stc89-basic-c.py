#!/usr/bin/env python3
"""Fit generated CrispBASIC C into STC89 flash before linking with SDCC."""
# SPDX-License-Identifier: MIT
import re
import sys
from pathlib import Path


def main():
    source = Path(sys.argv[1]).read_text()
    # The compact compiler emits a fixed runtime. SDCC retains unused static
    # helpers, so drop unreferenced generated functions before compiling.
    name = r'cb_[A-Za-z0-9_]+'
    definition = re.compile(
        rf'^static [^\n;]*?\b({name})\([^;\n]*\)[ \t]*\{{(?:[^\n]*\}}[ \t]*$|.*?^\}})',
        re.M | re.S,
    )
    functions = {match[1]: match[0] for match in definition.finditer(source)}
    outside = definition.sub('', source)
    used = set(re.findall(name, outside))
    pending = list(used & functions.keys())
    while pending:
        for reference in set(re.findall(name, functions[pending.pop()])) - used:
            used.add(reference)
            if reference in functions:
                pending.append(reference)
    generated = definition.sub(lambda match: match[0] if match[1] in used else '', source)
    # The compact target starts at 11.0592 MHz. This fixture uses 22.1184 MHz
    # and keeps the same 9600 baud console.
    generated = generated.replace('TH1 = 0xfd;', 'TH1 = 0xfa;').replace('TL1 = 0xfd;', 'TL1 = 0xfa;')
    Path(sys.argv[2]).write_text(generated)


if __name__ == '__main__':
    main()
