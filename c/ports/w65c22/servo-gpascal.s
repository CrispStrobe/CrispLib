! SPDX-License-Identifier: MIT
! 1 MHz W65C22 at $7FF0. Keep ACK's C call overhead outside the waveform.
.define _crisp_via_servo_run
.sect .text
.sect .rom
.sect .data
.sect .bss
.sect .end
.sect .zero
.sect .vectors
.sect .datacopy

.sect .text
_crisp_via_servo_run:
    tya
    pha
servo_frame:
    lda _crisp_via_servo_high
    sta 0x7ff0
    lda _crisp_via_servo_on_ticks
    sta 0x7ff4
    lda _crisp_via_servo_on_ticks+1
    sta 0x7ff5
    jsr servo_wait
    bcs servo_timeout
    lda _crisp_via_servo_low
    sta 0x7ff0
    lda _crisp_via_servo_off_ticks
    sta 0x7ff4
    lda _crisp_via_servo_off_ticks+1
    sta 0x7ff5
    jsr servo_wait
    bcs servo_timeout
    lda _crisp_via_servo_frames
    bne servo_decrement
    dec _crisp_via_servo_frames+1
servo_decrement:
    dec _crisp_via_servo_frames
    lda _crisp_via_servo_frames
    ora _crisp_via_servo_frames+1
    bne servo_frame
    lda #0
    sta RETURN
    sta RETURN+1
    jmp servo_done

servo_timeout:
    lda _crisp_via_servo_low
    sta 0x7ff0
    lda #0xfe
    sta RETURN
    lda #0xff
    sta RETURN+1
servo_done:
    pla
    tay
    rts

! The longest normal wait is 19 ms. Abort after roughly 45 ms.
servo_wait:
    ldx #0
    ldy #16
    lda #0x40
servo_poll:
    bit 0x7ffd
    bne servo_tick
    dex
    bne servo_poll
    dey
    bne servo_poll
    sec
    rts
servo_tick:
    clc
    rts
