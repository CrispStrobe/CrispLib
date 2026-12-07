! SPDX-License-Identifier: MIT
.sect .text
.sect .rom
.sect .data
.sect .bss
.define _errno, .trppc, .ignmask, _environ, _end, .trp
.comm _errno, 4
.comm .trppc, 4
.comm .ignmask, 4
.sect .data
begdata:
_environ: .data4 0
.sect .rom
begrom:
.sect .bss
begbss:
_end:
.sect .text
.data4 0x20001000
.data4 _reset
.data4 _fault
.data4 _fault
.space 48 ! Reserved core vectors. Firmware runs with interrupts masked.
.thumb_func
_reset:
    cpsid i
    ldr r0, =endrom
    ldr r1, =begdata
    ldr r2, =enddata
1:
    cmp r1, r2
    beq 2f
    ldr r3, [r0]
    str r3, [r1]
    adds r0, #4
    adds r1, #4
    b 1b
2:
    ldr r1, =begbss
    ldr r2, =endbss
    movs r3, #0
3:
    cmp r1, r2
    beq 4f
    str r3, [r1]
    adds r1, #4
    b 3b
4:
    bl _stm32_startup
    bl _main
    push {r0}
    bl __exit
.trp:
.thumb_func
_fault:
    b _fault
.ltorg

.define .hol0
.comm .hol0, 8
