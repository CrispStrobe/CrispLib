/* SPDX-License-Identifier: MIT */
/* Servo frames on P1.0 at 22.1184 MHz / 12. Timer 0 runs in mode 1;
 * leave the UART's Timer 1 mode and reload value intact. */
#ifdef CRISP_STC89_ASM_ACK
    .sect .text
    .sect .rom
    .sect .data
    .sect .bss
    .sect .text
    .define _crisp_stc89_servo_transfer
#else
    .globl _crisp_stc89_servo_transfer
    .globl _crisp_stc89_servo_frame
    .area CSEG (CODE)
#endif

#define TMOD 0x89
#define TL0 0x8a
#define TH0 0x8c
#define TR0 0x8c
#define TF0 0x8d
#define ET0 0xa9
#define SERVO 0x90
#define FRAME _crisp_stc89_servo_frame

_crisp_stc89_servo_transfer:
    push 0xe0
    push 0x82
    push 0x83
    push 0xd0
    push 0x02
    push 0x03
    push 0x05
    push 0x06
    push 0x07
    mov dptr,#FRAME
    movx a,@dptr
    mov r5,a
    inc dptr
    movx a,@dptr
    mov r6,a
    inc dptr
    movx a,@dptr
    mov r7,a
    inc dptr
    clr TR0
    clr ET0
    clr SERVO
    anl TMOD,#0xf0
    orl TMOD,#1

    /* Establish a low interval after the reset latch's high state. */
    mov TH0,#0xf8
    mov TL0,#0xcd
    mov r3,#16
    lcall servo_wait
    jc servo_finish

servo_next:
    cjne r5,#1,servo_high_two
    mov TH0,#0xf8
    mov TL0,#0xdf
    sjmp servo_high
servo_high_two:
    mov TH0,#0xf1
    mov TL0,#0xad
servo_high:
    mov r3,#16
    setb SERVO
    lcall servo_wait
    clr SERVO
    jc servo_finish

    /* Trim 55 ticks for GPIO, reload/poll and loop overhead. */
    cjne r5,#1,servo_low_two
    mov TH0,#0x77
    mov TL0,#0x6a
    sjmp servo_low
servo_low_two:
    mov TH0,#0x7e
    mov TL0,#0x9d
servo_low:
    mov r3,#64
    lcall servo_wait
    jc servo_finish
    mov a,r6
    jnz servo_decrement
    dec r7
servo_decrement:
    dec r6
    mov a,r6
    orl a,r7
    jnz servo_next
servo_finish:
    clr SERVO
    clr a
    rlc a
    movx @dptr,a
    pop 0x07
    pop 0x06
    pop 0x05
    pop 0x03
    pop 0x02
    pop 0xd0
    pop 0x83
    pop 0x82
    pop 0xe0
    ret

servo_wait:
    mov r2,#0
    clr TF0
    setb TR0
servo_poll:
    jb TF0,servo_elapsed
    djnz r2,servo_poll
    djnz r3,servo_poll
    clr TR0
    setb c
    ret
servo_elapsed:
    clr TR0
    clr c
    ret
