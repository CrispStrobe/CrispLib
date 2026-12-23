! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define .avr_putc
.extern _crisp_atmega328p_console_put, .avr_uart_putc
.sect .text

! Preserve the ACK console probe's length, SRAM pointer and flash pointer.
! The C capture function takes an integer on the EM22 argument stack.
.avr_putc:
	push r20
	push r21
	push r26
	push r27
	push r30
	push r31
	push r24
	push r1
	push r24
	call _crisp_atmega328p_console_put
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
	jmp .avr_uart_putc
