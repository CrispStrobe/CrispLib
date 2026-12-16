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
    unsigned char dynamic_payloads;
    unsigned char address_width;
    unsigned char reading_pipes;
    unsigned char tx_address[5], rx0_address[5];
};

/* Fixed-width payloads, a 5-byte address, 1 Mbps, 16-bit CRC and no auto-ACK.
 * Address bytes are in the order written to the SPI registers.
 * Returns 0 on success, -1 for invalid arguments or -2 for bus/GPIO failure or failed radio readback. */
int crisp_nrf24_init(struct crisp_nrf24 *, int channel,
                     const unsigned char address[5], int payload_size);
/* Configure pipe 0 before listening or sending. Both peers must enable ACK.
 * Retries are 0..15 and delay_us is 250..4000 in steps of 250. A failed
 * write or readback requires reinitializing the radio. */
int crisp_nrf24_set_auto_ack(struct crisp_nrf24 *, int enabled, int retries, int delay_us);
/* Configure both peers in standby after enabling auto-ACK. Changing mode
 * clears both FIFOs. A failed configuration requires reinitializing. */
int crisp_nrf24_set_dynamic_payloads(struct crisp_nrf24 *, int enabled);
/* The network configuration calls run in standby. Address bytes follow SPI
 * order. Pipes 2..5 use address[0] and share pipe 1's remaining bytes. */
int crisp_nrf24_address_width(struct crisp_nrf24 *, int width);
int crisp_nrf24_open_tx(struct crisp_nrf24 *, const unsigned char *address);
int crisp_nrf24_open_rx(struct crisp_nrf24 *, int pipe, const unsigned char *address);
int crisp_nrf24_close_rx(struct crisp_nrf24 *, int pipe);
/* Rate is 250, 1000 or 2000 kbps. PA level is 0..3. CRC is 0, 8 or 16 bits.
 * With auto-ACK enabled the radio enforces CRC. */
int crisp_nrf24_set_rf(struct crisp_nrf24 *, int rate, int power, int crc);
/* ACK mask covers pipes 0..5. Keep bit 0 set to use dynamic lengths in PTX.
 * Fixed and dynamic pipes can coexist. Selective NO_ACK uses send_no_ack.
 * Changing these settings clears both FIFOs. */
int crisp_nrf24_network_ack(struct crisp_nrf24 *, int ack_mask, int dynamic_mask,
                            int ack_payload, int no_ack);
int crisp_nrf24_write_ack(struct crisp_nrf24 *, int pipe, const unsigned char *payload, int size);

int crisp_nrf24_listen(struct crisp_nrf24 *, int enabled);

/* Returns 0 once TX_DS is set, -3 on timeout, or -4 on MAX_RT.
 * With auto-ACK enabled, success confirms the peer radio acknowledged the
 * packet. With auto-ACK disabled, success confirms local transmission.
 * The length is 1..32 in dynamic mode, or the configured length in fixed mode. */
int crisp_nrf24_send(struct crisp_nrf24 *, const unsigned char *payload, int size);
/* FEATURE.EN_DYN_ACK must be enabled before sending a single NO_ACK packet. */
int crisp_nrf24_send_no_ack(struct crisp_nrf24 *, const unsigned char *payload, int size);

/* Queue one hardware FIFO entry without starting transmission. Returns 0
 * on success, or -7 if all three slots are occupied. NO_ACK requires EN_DYN_ACK.
 * Call start_tx once per drain, or again to retry the FIFO head after MAX_RT.
 * While draining, poll tx_status: 0 queued/in progress, 1 drained, -4 MAX_RT.
 * Polling stops CE on completion or MAX_RT and retains failed entries.
 * Use abort_tx to drop the remaining entries. Keep the radio in PTX until
 * drain or abort. Blocking send replaces any staged queue. */
int crisp_nrf24_queue(struct crisp_nrf24 *, const unsigned char *payload, int size, int no_ack);
int crisp_nrf24_start_tx(struct crisp_nrf24 *);
int crisp_nrf24_tx_status(struct crisp_nrf24 *);
int crisp_nrf24_abort_tx(struct crisp_nrf24 *);

/* Fixed mode. Returns 1 when a payload was read or 0 for an empty RX FIFO. */
int crisp_nrf24_receive(struct crisp_nrf24 *, unsigned char *payload, int size);
/* Dynamic mode. Returns the length (1..32) or 0 for an empty RX FIFO.
 * -5 means the buffer is too small and the packet remains queued.
 * -6 means a corrupt length; the RX FIFO is flushed. On any nonpositive
 * result the output buffer is unchanged. Capacity must be positive. */
int crisp_nrf24_receive_dynamic(struct crisp_nrf24 *, unsigned char *payload, int capacity);

/* Read a packet while listening or an ACK payload in PTX. Returns the length
 * and writes the pipe on success (PTX ACK on pipe 0). Same buffer and error
 * contract as receive_dynamic. */
int crisp_nrf24_receive_from(struct crisp_nrf24 *, unsigned char *payload,
                            int capacity, int *pipe);

#endif
