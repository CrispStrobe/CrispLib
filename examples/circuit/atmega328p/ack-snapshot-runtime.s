! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define avr_probe_init, _sensorreport, __trap
.extern _crisp_atmega328p_circuit_init, .avr_putc

.sect .text
avr_probe_init:
	jmp _crisp_atmega328p_circuit_init

! The fixture passes 0 for success, 1 for a mismatch, or an I2C fault code.
_sensorreport:
	in r30, 0x3d
	in r31, 0x3e
	ldd r19, Z+3
	tst r19
	breq ok
	cpi r19, 1
	breq error
	ldi r30, lo8(fault_text)
	ldi r31, hi8(fault_text)
	rcall write
	neg r19
	mov r24, r19
	subi r24, 208
	call .avr_putc
	ldi r24, 10
	jmp .avr_putc
ok:
	ldi r30, lo8(ok_text)
	ldi r31, hi8(ok_text)
	rjmp write
error:
	ldi r30, lo8(error_text)
	ldi r31, hi8(error_text)
write:
	lpm r24, Z+
	tst r24
	breq 1f
	call .avr_putc
	rjmp write
1:
	ret
__trap:
	rcall error
2:
	rjmp 2b

.sect .rom
ok_text:
	.asciz "SENSOR OK\n"
fault_text:
	.asciz "SENSOR FAULT -"
error_text:
	.asciz "SENSOR ERROR\n"
