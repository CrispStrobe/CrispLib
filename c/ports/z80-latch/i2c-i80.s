! SPDX-License-Identifier: MIT
! I2C Standard-mode on the 7.3728 MHz latch bench.
! Q5 and Q4 turn on low-side SCL and SDA sinks. Spare outputs stay idle.
.sect .text
.define _crisp_z80_i2c
_crisp_z80_i2c:
    push b
    lxi h,4
    dad sp
    mov a,m
    add a
    sta addr
    inx h
    inx h
    mov e,m
    inx h
    mov d,m
    xchg
    shld tx
    xchg
    inx h
    mov a,m
    sta remaining_tx
    inx h
    inx h
    mov e,m
    inx h
    mov d,m
    xchg
    shld rx
    xchg
    inx h
    mov a,m
    sta remaining_rx
    call start_idle
    jc timeout
    lda remaining_tx
    ora a
    jz receive
    lda addr
    call send_byte
    jc timeout
    jnz nack
send:
    lhld tx
    mov a,m
    inx h
    shld tx
    call send_byte
    jc timeout
    jnz nack
    lxi h,remaining_tx
    dcr m
    jnz send
    lda remaining_rx
    ora a
    jz success
    call start
    jc timeout
receive:
    lda addr
    ori 1
    call send_byte
    jc timeout
    jnz nack
read:
    mvi b,8
    mvi c,0
read_bit:
    mvi a,0x0c
    call clock
    jc timeout
    rar
    mov a,c
    ral
    mov c,a
    dcr b
    jnz read_bit
    lxi h,remaining_rx
    dcr m
    mvi a,0x1c
    jnz reply
    mvi a,0x0c
reply:
    call clock
    jc timeout
    lhld rx
    mov m,c
    inx h
    shld rx
    lda remaining_rx
    ora a
    jnz read
success:
    lxi b,0
    jmp finish
nack:
    lxi b,-3
finish:
    mvi a,0x3c
    out 0x40
    mvi a,0x1c
    out 0x40
    call wait_scl
    jc timeout
    mvi a,0x0c
    out 0x40
    call wait_idle
    jc timeout
    mov d,b
    mov e,c
    pop b
    ret
timeout:
    mvi a,0x0c
    out 0x40
    lxi d,-2
    pop b
    ret

start:
    mvi a,0x2c
    out 0x40
    nop
    nop
    nop
    nop
    nop
start_idle:
    mvi a,0x0c
    out 0x40
    call wait_idle
    rc
    mvi a,0x1c
    out 0x40
    nop
    nop
    nop
    nop
    mvi a,0x3c
    out 0x40
    ret

send_byte:
    mov c,a
    mvi b,8
send_bit:
    mov a,c
    add a
    mov c,a
    mvi a,0x0c
    jc bit_ready
    mvi a,0x1c
bit_ready:
    call clock
    rc
    dcr b
    jnz send_bit
    mvi a,0x0c
    jmp clock

! A contains the high-phase latch value. Return SDA in A with Z for low,
! or carry set on a stuck SCL. Preserve B/C and H/L across bit transfers.
clock:
    mov e,a
    ori 0x20
    out 0x40
    nop
    nop
    mov a,e
    out 0x40
    call wait_scl
    rc
    in 0x41
    ani 1
    mov d,a
    mov a,e
    ori 0x20
    out 0x40
    mov a,d
    ora a
    ret

wait_scl:
    mvi d,255
scl_poll:
    in 0x41
    ani 2
    rnz
    dcr d
    jnz scl_poll
    stc
    ret
wait_idle:
    mvi d,255
idle_poll:
    in 0x41
    ani 3
    cpi 3
    rz
    dcr d
    jnz idle_poll
    stc
    ret

.sect .bss
addr: .space 1
remaining_tx: .space 1
remaining_rx: .space 1
tx: .space 2
rx: .space 2
