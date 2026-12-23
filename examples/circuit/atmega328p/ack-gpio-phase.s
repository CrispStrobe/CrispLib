! SPDX-License-Identifier: MIT
.define _clstep
.sect .text
_clstep:
    in r30, 0x3d
    in r31, 0x3e
    ldd r19, Z+3
    cpi r19, 1
    breq press
    cpi r19, 6
    breq pressed
    cpi r19, 2
    breq release
    cpi r19, 7
    brne error
    ldi r30, lo8(released_text)
    ldi r31, hi8(released_text)
    rjmp write
press:
    ldi r30, lo8(press_text)
    ldi r31, hi8(press_text)
    rjmp write
pressed:
    ldi r30, lo8(pressed_text)
    ldi r31, hi8(pressed_text)
    rjmp write
release:
    ldi r30, lo8(release_text)
    ldi r31, hi8(release_text)
    rjmp write

.sect .rom
press_text:
    .asciz "PRESS\n"
pressed_text:
    .asciz "PRESSED\n"
release_text:
    .asciz "RELEASE\n"
released_text:
    .asciz "RELEASED\n"
