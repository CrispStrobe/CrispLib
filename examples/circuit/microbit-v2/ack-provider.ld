/* SPDX-License-Identifier: MIT */
MEMORY
{
    FLASH (rx) : ORIGIN = 0x8000, LENGTH = 8K
}
ENTRY(clcircuit)
SECTIONS
{
    .text : { KEEP(*(.text.clcircuit)) *(.text*) *(.rodata*) } > FLASH
    .data : { *(.data*) } > FLASH
    .bss : { *(.bss*) *(COMMON) } > FLASH
    ASSERT(clcircuit == 0x8000, "ACK expects clcircuit at the provider boundary")
    ASSERT(SIZEOF(.data) == 0 && SIZEOF(.bss) == 0, "ACK provider requires stateless data")
}
