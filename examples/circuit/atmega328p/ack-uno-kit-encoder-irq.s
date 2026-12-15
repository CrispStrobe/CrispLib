! SPDX-License-Identifier: MIT
! Place this object first in the ACK controls/encoder link. The ordinary
! boot object still owns _start, data copy, BSS zeroing and UART startup.
.sect .text; .sect .rom; .sect .data; .sect .bss
.extern _start, __trap, crisp_uno_encoder_irq
.sect .text
	jmp _start	! Reset
	jmp __trap	! INT0
	jmp __trap	! INT1
	jmp encoder_isr	! PCINT0, word address 0x0006
	jmp __trap	! PCINT1
	jmp __trap	! PCINT2
	jmp __trap	! WDT
	jmp __trap	! TIMER2 COMPA
	jmp __trap	! TIMER2 COMPB
	jmp __trap	! TIMER2 OVF
	jmp __trap	! TIMER1 CAPT
	jmp __trap	! TIMER1 COMPA
	jmp __trap	! TIMER1 COMPB
	jmp __trap	! TIMER1 OVF
	jmp __trap	! TIMER0 COMPA
	jmp __trap	! TIMER0 COMPB
	jmp __trap	! TIMER0 OVF
	jmp __trap	! SPI
	jmp __trap	! USART RX
	jmp __trap	! USART UDRE
	jmp __trap	! USART TX
	jmp __trap	! ADC
	jmp __trap	! EEPROM ready
	jmp __trap	! Analog comparator
	jmp __trap	! TWI
	jmp __trap	! SPM ready

! An interrupt can land between any two generated instructions. Preserve
! every GPR and the flag register across the ordinary ACK C call. The AVR
! hardware already saved PC and cleared the global interrupt enable bit.
encoder_isr:
	push r0
	in r0, 0x3f
	push r0
	push r1
	push r2
	push r3
	push r4
	push r5
	push r6
	push r7
	push r8
	push r9
	push r10
	push r11
	push r12
	push r13
	push r14
	push r15
	push r16
	push r17
	push r18
	push r19
	push r20
	push r21
	push r22
	push r23
	push r24
	push r25
	push r26
	push r27
	push r28
	push r29
	push r30
	push r31
	clr r1
	call crisp_uno_encoder_irq
	pop r31
	pop r30
	pop r29
	pop r28
	pop r27
	pop r26
	pop r25
	pop r24
	pop r23
	pop r22
	pop r21
	pop r20
	pop r19
	pop r18
	pop r17
	pop r16
	pop r15
	pop r14
	pop r13
	pop r12
	pop r11
	pop r10
	pop r9
	pop r8
	pop r7
	pop r6
	pop r5
	pop r4
	pop r3
	pop r2
	pop r1
	pop r0
	out 0x3f, r0
	pop r0
	reti
