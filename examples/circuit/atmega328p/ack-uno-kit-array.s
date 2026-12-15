! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define ack_avr_read_char
.sect .text
! Pascal string assignment reads either an SRAM array or a flash literal.
! The build checks that all ROM literals start above SRAM (0x08ff).
ack_avr_read_char:
	in r30, 0x3d
	in r31, 0x3e
	ldd r26, Z+3
	ldd r27, Z+4
	cpi r27, 9
	brlo 1f
	movw r30, r26
	lpm r24, Z
	rjmp 2f
1:
	ld r24, X
2:
	clr r25
	ret
