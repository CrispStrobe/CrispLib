! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define avr_probe_init, _avr_putc, i2cok, i2cheld, i2cerror, __trap
.define ack_avr_read_char
.extern crisp_atmega328p_circuit_init, crisp_atmega328p_console_put, _avr_uart_putc

.sect .text
avr_probe_init:
	jmp crisp_atmega328p_circuit_init

! Preserve the ACK console probe's length, SRAM pointer and flash pointer.
! The C capture function takes an integer on the EM22 argument stack.
_avr_putc:
	push r20
	push r21
	push r26
	push r27
	push r30
	push r31
	push r24
	push r1
	push r24
	call crisp_atmega328p_console_put
	pop r0
	pop r0
	tst r24
	pop r24
	pop r31
	pop r30
	pop r27
	pop r26
	pop r21
	pop r20
	breq 1f
	ret
1:
	jmp _avr_uart_putc

! The fixture's .rom lies above the 0x08ff end of ATmega328P SRAM.
! Pascal assignments can read from a flash literal or from an SRAM array.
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
