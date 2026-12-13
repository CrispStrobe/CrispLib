! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define avr_probe_init, i2cok, i2cheld, i2cerror, __trap
.extern crisp_atmega328p_circuit_init, _avr_uart_putc

.sect .text
avr_probe_init:
	jmp crisp_atmega328p_circuit_init

i2cok:
	ldi r30, lo8(ok)
	ldi r31, hi8(ok)
	rjmp report
i2cheld:
	ldi r30, lo8(held)
	ldi r31, hi8(held)
	rjmp report
i2cerror:
	ldi r30, lo8(error)
	ldi r31, hi8(error)
report:
	lpm r24, Z+
	tst r24
	breq 1f
	call _avr_uart_putc
	rjmp report
1:
	ret
__trap:
	rcall i2cerror
2:
	rjmp 2b

.sect .rom
ok:
	.asciz "I2C OK\n"
held:
	.asciz "I2C HELD\n"
error:
	.asciz "I2C ERROR\n"
