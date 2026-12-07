/* SPDX-License-Identifier: MIT */
ENTRY(reset)
MEMORY
{
    FLASH (rx) : ORIGIN = 0x08000000, LENGTH = DEFINED(stm32_g030) ? 32K : 16K
    RAM (rw) : ORIGIN = 0x20000000, LENGTH = DEFINED(stm32_g030) ? 8K : 4K
}
_stack_top = ORIGIN(RAM) + LENGTH(RAM);
_heap_limit = _stack_top - 1024;
SECTIONS
{
    .vectors : { KEEP(*(.vectors)) } > FLASH
    .text : { *(.text*) *(.rodata*) } > FLASH
    .ARM.exidx : { *(.ARM.exidx*) } > FLASH
    .data : ALIGN(4) { _data_start = .; *(.data*); . = ALIGN(4); _data_end = .; } > RAM AT > FLASH
    _data_load = LOADADDR(.data);
    .bss (NOLOAD) : ALIGN(4) { _bss_start = .; *(.bss*) *(COMMON); . = ALIGN(8); _heap_start = .; } > RAM
    ASSERT(_heap_start <= _heap_limit, "No RAM for the stack")
    /DISCARD/ : { *(.note*) *(.comment*) }
}
