/* SPDX-License-Identifier: MIT */
/* The ACK guest uses the first 8 KiB of flash and the first 2560 bytes
 * of RAM. Both sides share the last 1024 bytes of RAM as a stack. */
ENTRY(service_entry)
MEMORY
{
  FLASH (rx) : ORIGIN = 0x08002000, LENGTH = 8K
  RAM (rw) : ORIGIN = 0x20000a00, LENGTH = 512
}
SECTIONS
{
  .entry : { KEEP(*(.service_entry)) } > FLASH
  .text : { *(.text*) *(.rodata*) } > FLASH
  .data : ALIGN(4) { _ram_data = .; *(.data*); . = ALIGN(4); _end_data = .; } > RAM AT > FLASH
  _init_data = LOADADDR(.data);
  .bss (NOLOAD) : ALIGN(4) { _bss = .; *(.bss*) *(COMMON); . = ALIGN(4); _end_bss = .; } > RAM
  /DISCARD/ : { *(.ARM.exidx*) *(.note*) *(.comment*) }
}
