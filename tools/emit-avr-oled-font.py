#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Emit the CrispLib font into the ACK AVR program-memory section."""
from pathlib import Path
import re
import sys

source = Path(sys.argv[1]).read_text()
table = source.split("glyphs[95][8]", 1)[1]
values = re.findall(r"0x[0-9A-Fa-f]{2}", table)
if len(values) != 95 * 8:
    raise SystemExit("Expected 95 eight-byte glyphs")

print("""! Generated from c/core/ssd1306_font.h.
.sect .text; .sect .rom; .sect .data; .sect .bss
.define crisp_avr_glyph_row
.sect .text
crisp_avr_glyph_row:
    in r30, 0x3d
    in r31, 0x3e
    ldd r24, Z+3
    ldd r25, Z+4
    ldi r30, lo8(glyphs)
    ldi r31, hi8(glyphs)
    add r30, r24
    adc r31, r25
    lpm r24, Z
    clr r25
    ret

.sect .rom
glyphs:""")
for row in range(0, len(values), 8):
    print(".data1 " + ", ".join(values[row:row + 8]))
