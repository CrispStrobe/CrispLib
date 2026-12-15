/* SPDX-License-Identifier: MIT */
#ifndef CRISP_NRF24_H
#define CRISP_NRF24_H

#include "crisp/spi_peripherals.h"

/* SPI mode 0, MSB first. Each transfer controls CSN for one entire frame.
 * CE must be a separate GPIO. Start with a zero-initialized radio. */
struct crisp_nrf24 {
    struct crisp_spi_bus spi;
    int (*ce)(void *context, int level);
    void (*delay_us)(void *context, unsigned int us);
    unsigned char payload_size;
    unsigned char listening;
};

/* Fixed-width payloads, a 5-byte address, 1 Mbps, 16-bit CRC and no auto-ACK.
 * Address bytes are in the order written to the SPI registers.
 * Returns 0 on success, -1 for invalid arguments or -2 for bus/GPIO failure or failed radio readback. */
int crisp_nrf24_init(struct crisp_nrf24 *, int channel,
                     const unsigned char address[5], int payload_size);
int crisp_nrf24_listen(struct crisp_nrf24 *, int enabled);

/* Returns 0 once TX_DS is set, -3 on timeout, or -4 on MAX_RT.
 * TX_DS with auto-ACK disabled confirms transmission only. */
int crisp_nrf24_send(struct crisp_nrf24 *, const unsigned char *payload, int size);

/* Returns 1 when a payload was read, 0 for an empty RX FIFO, or an error. */
int crisp_nrf24_receive(struct crisp_nrf24 *, unsigned char *payload, int size);

#endif
