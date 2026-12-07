! SPDX-License-Identifier: MIT
! Low-byte port 40h drives the latch. Read 41h bit 2 for MISO.
.sect .text
.define _crisp_latch_read
.define _crisp_z80_spi_frame

_crisp_latch_read:
    in 0x41
    mov e,a
    mvi d,0
    ret

_crisp_z80_spi_frame:
    push b
    push d
    lxi h,_crisp_z80_spi_buffer
    lda _crisp_z80_spi_select
    mov d,a
    out 0x40
1:
    mov c,m
    mvi b,8
    mvi e,0
2:
    mov a,c
    add a
    mov c,a
    mov a,d
    jnc 3f
    ori 2
3:
    out 0x40
    ori 1
    out 0x40
    in 0x41
    ani 4
    adi 252
    mov a,e
    ral
    mov e,a
    mov a,d
    out 0x40
    dcr b
    jnz 2b
    mov m,e
    inx h
    lda _crisp_z80_spi_count
    dcr a
    sta _crisp_z80_spi_count
    jnz 1b
    mvi a,12
    out 0x40
    pop d
    pop b
    ret
