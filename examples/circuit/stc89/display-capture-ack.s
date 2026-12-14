! SPDX-License-Identifier: MIT
! Interpose ACK's character sink. Keep the EM call stack idle while PRINT
! borrows the UART. The restore call drives the display from the buffer.
.sect .text
.sect .rom
.sect .data
.sect .bss
.sect .end
.sect .idata
.sect .ibss

.define .putc, .stacktop
! This polled UART/I2C application leaves hardware interrupts disabled.
.stacktop = 0x0100
.extern .prtc, _crisp_stc89_display_capture
.sect .text
.putc:
    push 0x82
    push 0x83
    push 0xd0
    push 0xf0
    mov 0xf0,a
    mov dptr,#_crisp_stc89_display_capture
    movx a,@dptr
    jz 2f
    mov a,0xf0
    cjne a,#13,1f
    sjmp 3f
1:
    cjne a,#10,1f
    sjmp 3f
1:
    inc dptr
    movx a,@dptr
    cjne a,#16,1f
    sjmp 3f
1:
    inc a
    movx @dptr,a
    add a,0x82
    mov 0x82,a
    clr a
    addc a,0x83
    mov 0x83,a
    mov a,0xf0
    movx @dptr,a
    sjmp 3f
2:
    mov a,0xf0
    pop 0xf0
    pop 0xd0
    pop 0x83
    pop 0x82
    ljmp .prtc
3:
    mov a,0xf0
    pop 0xf0
    pop 0xd0
    pop 0x83
    pop 0x82
    ret
