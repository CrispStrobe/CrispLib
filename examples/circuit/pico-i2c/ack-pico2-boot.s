! SPDX-License-Identifier: MIT
! Thumb EM runtime entered by the Pico SDK after clocks and UART are ready.
.sect .text
.sect .rom
.sect .data
.sect .bss

.define _reset, __exit, _write, _read, .trp, _fault
.extern _main

.sect .text
_vectors:
    .data4 0x20080000
    .data4 _reset
    .data4 _fault
    .data4 _fault

    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault
    .data4 _fault

    ! The SDK disables interrupts before handing off the core.
.thumb_func
_reset:
    ldr r0, =_vectors
    ldr r1, [r0]
    mov sp, r1
    ldr r1, =0xe000ed08
    str r0, [r1]
    ldr r0, =endrom
    ldr r1, =begdata
    ldr r2, =enddata
1:  cmp r1, r2
    beq 2f
    ldr r3, [r0]
    str r3, [r1]
    adds r0, r0, #4
    adds r1, r1, #4
    b 1b
2:  ldr r1, =begbss
    ldr r2, =endbss
    movs r3, #0
3:  cmp r1, r2
    beq 4f
    str r3, [r1]
    adds r1, r1, #4
    b 3b
4:  bl _main
    push {r0}
    bl __exit

! Thumb ACK leaves the first argument at SP, with the result in r0.
_write:
    ldr r1, [sp, #4]
    ldr r0, [sp, #8]
    ldr r2, =0x40070000
    cmp r0, #0
    beq 3f
1:  ldr r3, [r2, #0x18]
    lsls r3, r3, #26
    bmi 1b
    ldrb r3, [r1]
    str r3, [r2]
    adds r1, r1, #1
    subs r0, r0, #1
    bne 1b
3:  ldr r0, [sp, #8]
    bx lr

_read:
    movs r0, #0
    bx lr

.trp:
    adds r0, #128
    push {r0}
    bl __exit

__exit:
    ldr r0, [sp]
    b _park

.thumb_func
_fault:
    ldr r0, =0xdead
_park:
    ldr r1, =_exit_status
    str r0, [r1]
1:  b 1b

.ltorg
.define _errno, .trppc, .ignmask, _environ, _end, .hol0
.comm _errno, 4
.comm .trppc, 4
.comm .ignmask, 4
.comm .hol0, 8
.comm _exit_status, 4
.sect .data
begdata:
_environ:
    .data4 0
.sect .rom
begrom:
.sect .bss
begbss:
_end:
