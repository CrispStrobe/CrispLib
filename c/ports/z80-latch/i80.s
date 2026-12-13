! SPDX-License-Identifier: MIT
! ACK i80 ABI. Low 8 address bits of a Z80 I/O cycle select port 0x40.
.sect .text
.define _crisp_latch_write
.define _crisp_z80_tick_ms
.define _crisp_latch_read
_crisp_latch_write:
    lxi h,2
    dad sp
    mov a,m
    out 0x40
    ret

! Approximately 1 ms at 7.3728 MHz, including caller overhead.
_crisp_z80_tick_ms:
    push b
    lxi b,297
1:
    dcx b
    mov a,b
    ora c
    jnz 1b
    pop b
    ret

_crisp_latch_read:
    in 0x41
    mov e,a
    mvi d,0
    ret
