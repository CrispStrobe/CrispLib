/* SPDX-License-Identifier: MIT */
MEMORY
{
    FLASH (rx) : ORIGIN = 0, LENGTH = 512K
    SRAM (rwx) : ORIGIN = 0x20000000, LENGTH = 128K
}
stack_top = ORIGIN(SRAM) + LENGTH(SRAM);
SECTIONS
{
    .text : { KEEP(*(.vectors)) *(.text*) *(.rodata*) . = ALIGN(4); } > FLASH
    .data : { data_start = .; *(.data*) . = ALIGN(4); data_end = .; } > SRAM AT> FLASH
    rom_data = LOADADDR(.data);
    .bss (NOLOAD) : { bss_start = .; *(.bss*) *(COMMON) . = ALIGN(4); bss_end = .; } > SRAM
    _end = .;
    PROVIDE(end = .);
}
