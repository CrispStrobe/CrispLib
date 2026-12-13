/* SPDX-License-Identifier: MIT */
/* Shared ACK and SDCC 8051 transport for the VEML7700's 10 kHz SCL
 * minimum. At 22.1184 MHz in 12T mode, pad both half periods for
 * Standard-mode timing. Bit writes preserve the other port latch. */
#ifdef CRISP_VEML_ACK
    .sect .text
    .sect .rom
    .sect .data
    .sect .bss
    .sect .text
    .define _crisp_stc89_veml_i2c
#else
    .globl _crisp_stc89_veml_i2c
    .globl _crisp_stc89_veml_frame
    .area CSEG (CODE)
#endif

#define SCL 0x96
#define SDA 0x97
#define FRAME _crisp_stc89_veml_frame
#define STATUS 8
#define READ_OFFSET 6

_crisp_stc89_veml_i2c:
    push 0xe0
    push 0x82
    push 0x83
    push 0xd0
    push 0x01
    push 0x02
    push 0x03
    push 0x04
    push 0x05
    push 0x06
    push 0x07
    mov dptr,#FRAME
    movx a,@dptr
    mov r6,a
    inc dptr
    movx a,@dptr
    mov r4,a
    inc dptr
    movx a,@dptr
    mov r5,a
    inc dptr
    mov r7,#0
    lcall veml_start
    jc veml_timeout
    mov a,r6
    lcall veml_write
    mov a,r7
    jnz veml_finish
veml_send:
    movx a,@dptr
    inc dptr
    lcall veml_write
    mov a,r7
    jnz veml_finish
    djnz r4,veml_send
    mov a,r5
    jz veml_finish

    lcall veml_start
    jc veml_timeout
    mov a,r6
    orl a,#1
    lcall veml_write
    mov a,r7
    jnz veml_finish
    mov dptr,#FRAME+READ_OFFSET
veml_receive:
    lcall veml_read
    movx @dptr,a
    mov a,r7
    jnz veml_finish
    inc dptr
    djnz r5,veml_receive
veml_finish:
    mov a,r7
    cjne a,#0xfe,veml_stop
    sjmp veml_release
veml_stop:
    clr SDA
    lcall veml_pad
    lcall veml_clock_up
    jc veml_timeout
    lcall veml_pad
    setb SDA
    lcall veml_pad
    jnb SDA,veml_timeout
    sjmp veml_release
veml_timeout:
    mov r7,#0xfe
veml_release:
    setb SCL
    setb SDA
    mov dptr,#FRAME+STATUS
    mov a,r7
    movx @dptr,a
    pop 0x07
    pop 0x06
    pop 0x05
    pop 0x04
    pop 0x03
    pop 0x02
    pop 0x01
    pop 0xd0
    pop 0x83
    pop 0x82
    pop 0xe0
    ret

veml_start:
    setb SDA
    lcall veml_pad
    lcall veml_clock_up
    jc veml_start_fail
    lcall veml_pad
    jnb SDA,veml_start_fail
    clr SDA
    lcall veml_pad
    clr SCL
    clr c
    ret
veml_start_fail:
    setb c
    ret

veml_write:
    mov r1,a
    mov r2,#8
veml_write_bit:
    mov a,r1
    rlc a
    mov r1,a
    mov SDA,c
    lcall veml_clock
    jc veml_byte_timeout
    djnz r2,veml_write_bit
    setb SDA
    lcall veml_clock_up_padded
    jc veml_byte_timeout
    mov c,SDA
    clr SCL
    jnc veml_write_done
    mov r7,#0xfd
veml_write_done:
    ret

veml_read:
    mov r1,#0
    mov r2,#8
    setb SDA
veml_read_bit:
    lcall veml_clock_up_padded
    jc veml_byte_timeout
    mov c,SDA
    clr SCL
    mov a,r1
    rlc a
    mov r1,a
    djnz r2,veml_read_bit
    mov a,r5
    cjne a,#1,veml_read_ack
    setb SDA
    sjmp veml_read_finish
veml_read_ack:
    clr SDA
veml_read_finish:
    lcall veml_clock
    jc veml_byte_timeout
    mov a,r1
    ret
veml_byte_timeout:
    mov r7,#0xfe
    ret

veml_clock:
    lcall veml_clock_up_padded
    clr SCL
    ret

veml_clock_up_padded:
    lcall veml_pad
    lcall veml_clock_up
    jc veml_clock_done
    lcall veml_pad
veml_clock_done:
    ret

veml_clock_up:
    setb SCL
    mov r3,#200
veml_clock_wait:
    jb SCL,veml_released
    djnz r3,veml_clock_wait
    setb c
    ret
veml_released:
    clr c
    ret

veml_pad:
    nop
    nop
    nop
    nop
    nop
    nop
    ret
