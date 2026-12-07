/* SPDX-License-Identifier: MIT */
/* SPI mode 0, MSB first. Preserve the upper ORB latch bits at zero
 * so the same port can continue to serve open-drain I²C on PB6/PB7. */
#include "spi-pins.h"

#ifdef CRISP_VIA_ACK_T2
#define C_SYMBOL(name) _ ## name
.define C_SYMBOL(crisp_via_spi_transfer)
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
.global C_SYMBOL(crisp_via_spi_transfer)
.text
#endif

#define PORT_B CRISP_VIA_BASE
#define COUNT C_SYMBOL(crisp_via_spi_count)
#define SELECTED C_SYMBOL(crisp_via_spi_selected)
#define BUFFER C_SYMBOL(crisp_via_spi_buffer)
#define TX C_SYMBOL(crisp_via_spi_tx)
#define RX C_SYMBOL(crisp_via_spi_rx)

C_SYMBOL(crisp_via_spi_transfer):
    php
    sei
    tya
    pha
    lda SELECTED
    sta PORT_B
    ldy #0
via_spi_byte:
    lda BUFFER,y
    sta TX
    ldx #8
via_spi_bit:
    asl TX
    lda SELECTED
    bcc 1f
    ora #CRISP_VIA_SPI_MOSI
1:
    sta PORT_B
    ora #CRISP_VIA_SPI_CLOCK
    sta PORT_B
    lda PORT_B
    and #CRISP_VIA_SPI_MISO
    cmp #CRISP_VIA_SPI_MISO
    rol RX
    lda SELECTED
    sta PORT_B
    dex
    bne via_spi_bit
    lda RX
    sta BUFFER,y
    iny
    cpy COUNT
    bcc via_spi_byte
    lda #CRISP_VIA_SPI_IDLE
    sta PORT_B
    pla
    tay
    plp
    rts
