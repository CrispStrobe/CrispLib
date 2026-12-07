/* SPDX-License-Identifier: MIT */
/* W65C22 PB6 = SCL, PB7 = SDA. The ORB latch for PB6 and PB7 is zero.
 * Transfer a complete frame in one call so the CPU keeps clocking across
 * byte boundaries. DDR output drives low, DDR input releases the wire. */

#ifdef CRISP_VIA_ACK_T2
#define C_SYMBOL(name) _ ## name
.define C_SYMBOL(crisp_via_i2c_transfer)
.sect .text
.sect .rom
.sect .data
.sect .bss
.sect .end
.sect .zero
.sect .vectors
.sect .datacopy
.sect .text
#else
#define C_SYMBOL(name) name
.global C_SYMBOL(crisp_via_i2c_transfer)
.text
#endif

#ifdef CRISP_VIA_SPI
#include "spi-pins.h"
#else
#define CRISP_VIA_SPI_OUTPUTS 0
#endif
#define DDR_VALUE(value) value+CRISP_VIA_SPI_OUTPUTS
#define PORT_B CRISP_VIA_BASE
#define DDR_B CRISP_VIA_BASE+2
#define ADDRESS C_SYMBOL(crisp_via_i2c_address)
#define TX_COUNT C_SYMBOL(crisp_via_i2c_tx_count)
#define RX_COUNT C_SYMBOL(crisp_via_i2c_rx_count)
#define BUFFER C_SYMBOL(crisp_via_i2c_buffer)
#define SHIFT C_SYMBOL(crisp_via_i2c_shift)
#define STATUS C_SYMBOL(crisp_via_i2c_status)
#define SAVED_X C_SYMBOL(crisp_via_i2c_saved_x)

C_SYMBOL(crisp_via_i2c_transfer):
    /* Keep maskable interrupts from extending a clock period. */
    php
    sei
    tya
    pha
    lda #0
    sta STATUS
    jsr via_start
    bcc 1f
    jmp via_timeout
1:
    ldy #0
    lda TX_COUNT
    beq via_start_read
    lda ADDRESS
    jsr via_send_byte
    bcs via_failed
via_send_next:
    lda BUFFER,y
    jsr via_send_byte
    bcs via_failed
    iny
    cpy TX_COUNT
    bcc via_send_next
    lda RX_COUNT
    beq via_finish
    jsr via_start
    bcs via_timeout

via_start_read:
    ldy #0
    lda ADDRESS
    ora #1
    jsr via_send_byte
    bcs via_failed
via_read_next:
    jsr via_read_byte
    bcs via_timeout
    sta BUFFER,y
    iny
    cpy RX_COUNT
    lda #DDR_VALUE(0xc0)
    bcc 1f
    lda #DDR_VALUE(0x40)
1:
    sta DDR_B
    eor #0x40
    sta DDR_B
    jsr via_wait_clock
    bcs via_timeout
    ora #0x40
    sta DDR_B
    /* Release SDA while SCL stays low after the ACK. */
    lda #DDR_VALUE(0x40)
    sta DDR_B
    cpy RX_COUNT
    bcc via_read_next
    jmp via_finish

via_failed:
    cmp #3
    bne via_timeout
    sta STATUS
via_finish:
    /* STOP while the clock is high, including after an address NACK. */
    lda #DDR_VALUE(0xc0)
    sta DDR_B
    lda #DDR_VALUE(0x80)
    sta DDR_B
    jsr via_wait_clock
    bcs via_timeout
    lda #DDR_VALUE(0)
    sta DDR_B
    jsr via_wait_idle
    bcs via_timeout
    pla
    tay
    plp
    rts

via_timeout:
    lda #DDR_VALUE(0)
    sta DDR_B
    lda #2
    sta STATUS
    pla
    tay
    plp
    rts

via_start:
    lda #DDR_VALUE(0)
    sta DDR_B
    jsr via_wait_idle
    bcs 1f
    lda #DDR_VALUE(0x80)
    sta DDR_B
    lda #DDR_VALUE(0xc0)
    sta DDR_B
1:
    rts

/* Wait roughly 1 ms if a released line is held low. The fast clock
 * check preserves A and X so the byte loop never reloads its state. */
via_wait_clock:
    bit PORT_B
    bvs via_clock_high
    stx SAVED_X
    ldx #90
1:
    bit PORT_B
    bvs 2f
    dex
    bne 1b
    ldx SAVED_X
    sec
    rts
2:
    ldx SAVED_X
via_clock_high:
    clc
    rts

via_wait_idle:
    ldx #70
1:
    lda PORT_B
    and #0xc0
    cmp #0xc0
    beq 2f
    dex
    bne 1b
    sec
    rts
2:
    clc
    rts

/* Return carry set on a failed byte, with A = 2 (timeout) or 3 (NACK). */
via_send_byte:
    sta SHIFT
    ldx #8
1:
    asl SHIFT
    lda #DDR_VALUE(0xc0)
    bcc 2f
    lda #DDR_VALUE(0x40)
2:
    sta DDR_B
    eor #0x40
    sta DDR_B
    jsr via_wait_clock
    bcs 3f
    ora #0x40
    sta DDR_B
    dex
    bne 1b

    /* Release SDA for the receiver's ACK before raising SCL. */
    lda #DDR_VALUE(0x40)
    sta DDR_B
    lda #DDR_VALUE(0)
    sta DDR_B
    jsr via_wait_clock
    bcs 3f
    lda #DDR_VALUE(0x40)
    bit PORT_B
    sta DDR_B
    bmi 4f
    clc
    rts
3:
    lda #2
    sec
    rts
4:
    lda #3
    sec
    rts

via_read_byte:
    ldx #8
1:
    lda #DDR_VALUE(0)
    sta DDR_B
    jsr via_wait_clock
    bcs 2f
    lda PORT_B
    asl a
    rol SHIFT
    lda #DDR_VALUE(0x40)
    sta DDR_B
    dex
    bne 1b
    lda SHIFT
    clc
2:
    rts
