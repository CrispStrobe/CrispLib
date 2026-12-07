! SPDX-License-Identifier: MIT
! ACK puts every argument on the stack. AAPCS uses r0-r3 and an
! 8-byte-aligned stack with argument five at [sp].
.sect .text
.sect .rom
.sect .data
.sect .bss
.define _clcircuit, _crisp_stm32f030_circuit_init
.sect .text
.thumb_func
_clcircuit:
    ldr r0, [sp, #0]
    ldr r1, [sp, #4]
    ldr r2, [sp, #8]
    ldr r3, [sp, #12]
    push {r4-r6, lr}
    mov r4, sp
    ldr r5, [sp, #32]
    mov r6, sp
    sub r6, #8
    lsrs r6, r6, #3
    lsls r6, r6, #3
    mov sp, r6
    str r5, [sp, #0]
    ldr r6, =0x08002005
    blx r6
    mov sp, r4
    pop {r4-r6, pc}
.thumb_func
_crisp_stm32f030_circuit_init:
    push {r4, lr}
    mov r4, sp
    mov r1, sp
    lsrs r1, r1, #3
    lsls r1, r1, #3
    mov sp, r1
    ldr r0, =0x08002001
    blx r0
    mov sp, r4
    pop {r4, pc}
.ltorg
