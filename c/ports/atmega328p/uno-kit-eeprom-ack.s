! SPDX-License-Identifier: MIT
.sect .text; .sect .rom; .sect .data; .sect .bss
.define crisp_uno_eeprom_strobe
.sect .text
crisp_uno_eeprom_strobe:
	sbi 0x1f, 2
	sbi 0x1f, 1
	ret
