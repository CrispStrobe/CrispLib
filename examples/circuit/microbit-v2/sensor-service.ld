/* SPDX-License-Identifier: MIT */
/* ACK uses flash below 0x8000 and static RAM below 0x20010000. */
ENTRY(service_entry)
MEMORY
{
    FLASH (rx) : ORIGIN = 0x8000, LENGTH = 8K
    RAM (rw) : ORIGIN = 0x20010000, LENGTH = 1K
}
SECTIONS
{
    .entry : { KEEP(*(.service_entry)) } > FLASH
    .text : { *(.text*) *(.rodata*) } > FLASH
    .data : ALIGN(4) { _ram_data = .; *(.data*); . = ALIGN(4); _end_data = .; } > RAM AT> FLASH
    _init_data = LOADADDR(.data);
    .bss (NOLOAD) : ALIGN(4) { _bss = .; *(.bss*) *(COMMON); . = ALIGN(4); _end_bss = .; } > RAM
    /DISCARD/ : { *(.ARM.exidx*) *(.note*) *(.comment*) }
}
