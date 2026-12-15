! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define avr_probe_init, __trap
.extern crisp_atmega328p_circuit_init

.sect .text
avr_probe_init:
	jmp crisp_atmega328p_circuit_init

__trap:
	cli
1:
	rjmp 1b
