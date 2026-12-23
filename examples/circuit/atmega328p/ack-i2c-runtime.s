! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define avr_probe_init, _i2cok, _i2cheld, _i2cerror, __trap
.extern _crisp_atmega328p_circuit_init, .avr_uart_putc

.sect .text
avr_probe_init:
	jmp _crisp_atmega328p_circuit_init

_i2cok:
	ldi r30, lo8(ok)
	ldi r31, hi8(ok)
	rjmp report
_i2cheld:
	ldi r30, lo8(held)
	ldi r31, hi8(held)
	rjmp report
_i2cerror:
	ldi r30, lo8(error)
	ldi r31, hi8(error)
report:
	lpm r24, Z+
	tst r24
	breq 1f
	call .avr_uart_putc
	rjmp report
1:
	ret
__trap:
	rcall _i2cerror
2:
	rjmp 2b

.sect .rom
ok:
	.asciz "I2C OK\n"
held:
	.asciz "I2C HELD\n"
error:
	.asciz "I2C ERROR\n"
