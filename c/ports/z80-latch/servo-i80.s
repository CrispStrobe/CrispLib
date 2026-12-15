! SPDX-License-Identifier: MIT
! One 20 ms frame on latch Q0 at 7.3728 MHz.
! At this Z80 clock the wait loop takes 24 cycles per iteration.
.sect .text
.define _crisp_z80_servo_frame
_crisp_z80_servo_frame:
    push b
    lxi h,4
    dad sp
    mov a,m
    cpi 1
    jnz two_ms
    lxi b,306
    lxi d,5835
    jmp pulse
two_ms:
    lxi b,613
    lxi d,5528
pulse:
    mvi a,1
    out 0x40
1:
    dcx b
    mov a,b
    ora c
    jnz 1b
    xra a
    out 0x40
    mov b,d
    mov c,e
2:
    dcx b
    mov a,b
    ora c
    jnz 2b
    pop b
    ret
