! SPDX-License-Identifier: MIT
! ACK 6500 leaf function. Keep all three reads within one 256-cycle window.
.define _crisp_w65c22_t2_word
.sect .text
.sect .rom
.sect .data
.sect .bss
.sect .end
.sect .zero
.sect .vectors
.sect .datacopy

.sect .text
_crisp_w65c22_t2_word:
1:
    lda 0x7ff9
    ldx 0x7ff8
    cmp 0x7ff9
    bne 1b
    stx RETURN
    sta RETURN+1
    rts
