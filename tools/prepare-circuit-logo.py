#!/usr/bin/env python3
"""Add the generated Circuit reporters referenced by an editable Logo program."""
# SPDX-License-Identifier: MIT
import re
import sys
from pathlib import Path

library, program = (Path(arg).read_text() for arg in sys.argv[1:])
# Leave names defined by the program alone. Generated reporters only use
# the built-in clcircuit primitive, so they have no other dependencies.
code = re.sub(r';[^\r\n]*', '', program)
names = set(re.findall(r'\bcl[a-z0-9]+\b', code.lower()))
names.difference_update(re.findall(r'^\s*to\s+(\w+)', code.lower(), re.M))
for match in re.finditer(r'^to (\w+)\b[^\n]*\n.*?^end\s*$', library, re.M | re.S):
    if match[1] in names:
        print(match[0].rstrip(), end='\n\n')
print(program, end='')
