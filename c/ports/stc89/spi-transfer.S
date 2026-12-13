/* SPDX-License-Identifier: MIT */
/* Mode 0 at the STC89's 22.1184 MHz oscillator and 12T clock. Keep
 * CS low for the entire transfer. The frame holds a byte count and
 * up to three bytes, overwritten with the received bytes. */
#ifdef CRISP_STC89_ASM_ACK
    .sect .text
    .sect .rom
    .sect .data
    .sect .bss
    .sect .text
    .define _crisp_stc89_spi_shift
#else
    .globl _crisp_stc89_spi_shift
    .globl _crisp_stc89_spi_frame
    .area CSEG (CODE)
#endif

#define CLK 0x92
#define MOSI 0x93
#define MISO 0x94
#define CS 0x96

_crisp_stc89_spi_shift:
    push 0xe0
    push 0x82
    push 0x83
    push 0xd0
    push 0x01
    push 0x02
    push 0x03
    push 0x04
    mov dptr,#_crisp_stc89_spi_frame
    movx a,@dptr
    mov r4,a
    inc dptr
    clr CS
spi_byte:
    movx a,@dptr
    mov r1,a
    mov r2,#0
    mov r3,#8
spi_bit:
    mov a,r1
    rlc a
    mov r1,a
    mov MOSI,c
    nop
    setb CLK
    nop
    mov c,MISO
    mov a,r2
    rlc a
    mov r2,a
    clr CLK
    djnz r3,spi_bit
    mov a,r2
    movx @dptr,a
    inc dptr
    djnz r4,spi_byte
    setb CS
    clr MOSI
    pop 0x04
    pop 0x03
    pop 0x02
    pop 0x01
    pop 0xd0
    pop 0x83
    pop 0x82
    pop 0xe0
    ret
