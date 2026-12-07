/* SPDX-License-Identifier: MIT */
/* The ACK guest uses the first 8 KiB of flash and the first 2560 bytes
 * of RAM by default. A buffered OLED moves the service boundary to 2176
 * bytes and gives its provider 1104 bytes. The stack starts above both. */
ENTRY(service_entry)
MEMORY
{
  FLASH (rx) : ORIGIN = 0x08002000, LENGTH = 8K
  RAM (rw) : ORIGIN = DEFINED(crisp_oled_service) ? 0x20000880 : 0x20000a00,
             LENGTH = DEFINED(crisp_oled_service) ? 1104 : 512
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
