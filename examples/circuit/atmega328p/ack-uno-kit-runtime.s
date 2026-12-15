! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define main, avr_probe_init, __trap
.extern _m_a_i_n, crisp_atmega328p_circuit_init
.sect .text
main:
	call crisp_atmega328p_circuit_init
	jmp _m_a_i_n
avr_probe_init:
	ret
__trap:
	cli
1:
	rjmp 1b
