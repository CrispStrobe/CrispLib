/* SPDX-License-Identifier: MIT */
/* Compact STC89 I²C transport shared by ACK and SDCC. At 22.1184 MHz
 * in 12T mode, pad both half periods for Standard-mode timing.
 * Bit writes preserve the other port latch. */
#ifdef CRISP_STC89_ASM_ACK
    .sect .text
    .sect .rom
    .sect .data
    .sect .bss
    .sect .text
    .define _crisp_stc89_i2c_transfer
#else
    .globl _crisp_stc89_i2c_transfer
    .globl _crisp_stc89_i2c_frame
    .area CSEG (CODE)
#endif

#define SCL 0x96
#define SDA 0x97
#define FRAME _crisp_stc89_i2c_frame
#include "i2c-frame.h"
#define STATUS CRISP_STC89_I2C_STATUS
#define READ_OFFSET CRISP_STC89_I2C_READ_OFFSET

_crisp_stc89_i2c_transfer:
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
    lcall i2c_start
    jc i2c_timeout
    mov a,r4
    jz i2c_read_address
    mov a,r6
    lcall i2c_write
    mov a,r7
    jnz i2c_finish
i2c_send:
    movx a,@dptr
    inc dptr
    lcall i2c_write
    mov a,r7
    jnz i2c_finish
    djnz r4,i2c_send
    mov a,r5
    jz i2c_finish

    lcall i2c_start
    jc i2c_timeout
i2c_read_address:
    mov a,r6
    orl a,#1
    lcall i2c_write
    mov a,r7
    jnz i2c_finish
    mov dptr,#FRAME+READ_OFFSET
i2c_receive:
    lcall i2c_read
    movx @dptr,a
    mov a,r7
    jnz i2c_finish
    inc dptr
    djnz r5,i2c_receive
i2c_finish:
    mov a,r7
    cjne a,#0xfe,i2c_stop
    sjmp i2c_release
i2c_stop:
    clr SDA
    lcall i2c_pad
    lcall i2c_clock_up
    jc i2c_timeout
    lcall i2c_pad
    setb SDA
    lcall i2c_pad
    jnb SDA,i2c_timeout
    sjmp i2c_release
i2c_timeout:
    mov r7,#0xfe
i2c_release:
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

i2c_start:
    setb SDA
    lcall i2c_pad
    lcall i2c_clock_up
    jc i2c_start_fail
    lcall i2c_pad
    jnb SDA,i2c_start_fail
    clr SDA
    lcall i2c_pad
    clr SCL
    clr c
    ret
i2c_start_fail:
    setb c
    ret

i2c_write:
    mov r1,a
    mov r2,#8
i2c_write_bit:
    mov a,r1
    rlc a
    mov r1,a
    mov SDA,c
    lcall i2c_clock
    jc i2c_byte_timeout
    djnz r2,i2c_write_bit
    setb SDA
    lcall i2c_clock_up_padded
    jc i2c_byte_timeout
    mov c,SDA
    clr SCL
    jnc i2c_write_done
    mov r7,#0xfd
i2c_write_done:
    ret

i2c_read:
    mov r1,#0
    mov r2,#8
    setb SDA
i2c_read_bit:
    lcall i2c_clock_up_padded
    jc i2c_byte_timeout
    mov c,SDA
    clr SCL
    mov a,r1
    rlc a
    mov r1,a
    djnz r2,i2c_read_bit
    mov a,r5
    cjne a,#1,i2c_read_ack
    setb SDA
    sjmp i2c_read_finish
i2c_read_ack:
    clr SDA
i2c_read_finish:
    lcall i2c_clock
    jc i2c_byte_timeout
    mov a,r1
    ret
i2c_byte_timeout:
    mov r7,#0xfe
    ret

i2c_clock:
    lcall i2c_clock_up_padded
    clr SCL
    ret

i2c_clock_up_padded:
    lcall i2c_pad
    lcall i2c_clock_up
    jc i2c_clock_done
    lcall i2c_pad
i2c_clock_done:
    ret

i2c_clock_up:
    setb SCL
    mov r3,#200
i2c_clock_wait:
    jb SCL,i2c_released
    djnz r3,i2c_clock_wait
    setb c
    ret
i2c_released:
    clr c
    ret

i2c_pad:
    nop
    nop
    nop
    nop
    nop
    nop
    ret
