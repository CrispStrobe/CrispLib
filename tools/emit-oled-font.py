#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Emit the CrispLib font into an ACK program-memory section."""
from pathlib import Path
import re
import sys

source = Path(sys.argv[1]).read_text()
table = source.split("glyphs[95][8]", 1)[1]
values = re.findall(r"0x[0-9A-Fa-f]{2}", table)
if len(values) != 95 * 8:
    raise SystemExit("Expected 95 eight-byte glyphs")

if sys.argv[2:] == ["stc89"]:
    print("""! Generated from c/core/ssd1306_font.h.
.sect .text
.sect .rom
.sect .data
.sect .bss
.sect .end
.sect .idata
.sect .ibss
.define _crisp_stc89_font_row
.define .R2_crisp_stc89_font_row, .R4_crisp_stc89_font_row, .R6_crisp_stc89_font_row
.sect .text
_crisp_stc89_font_row:
    mov 0x82,0x08
    mov 0x83,0x09
    movx a,@dptr
    mov r6,a
    inc dptr
    movx a,@dptr
    mov r7,a
.R2_crisp_stc89_font_row:
.R4_crisp_stc89_font_row:
.R6_crisp_stc89_font_row:
    mov dptr,#glyphs
    mov a,r6
    add a,0x82
    mov 0x82,a
    mov a,r7
    addc a,0x83
    mov 0x83,a
    clr a
    movc a,@a+dptr
    mov 0x0e,a
    mov 0x0f,#0
    ret

.sect .rom
glyphs:""")
elif not sys.argv[2:]:
    print("""! Generated from c/core/ssd1306_font.h.
.sect .text; .sect .rom; .sect .data; .sect .bss
.define _crisp_avr_glyph_row
.sect .text
_crisp_avr_glyph_row:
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
else:
    raise SystemExit("Expected an optional stc89 target")

for row in range(0, len(values), 8):
    print(".data1 " + ", ".join(values[row:row + 8]))
