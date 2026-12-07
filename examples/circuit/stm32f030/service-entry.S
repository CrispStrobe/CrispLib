/* SPDX-License-Identifier: MIT */
/* Two AAPCS Thumb entry points at flash offsets 0x2000 and 0x2004. */
.syntax unified
.thumb
.section .service_entry,"ax",%progbits
.global service_entry
.thumb_func
service_entry:
    ldr r0, =service_init
    bx r0
    push {r4}
    ldr r4, =clcircuit
    mov ip, r4
    pop {r4}
    bx ip
    .ltorg
 .section .note.GNU-stack,"",%progbits
