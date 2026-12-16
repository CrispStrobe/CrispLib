/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_NRF24_H
#define CRISP_UNO_KIT_NRF24_H

/* Native Uno R3 flat integer ABI. Requires Timer 1 at 2 MHz. The radio
 * uses D9 CE, D10 CSN and hardware SPI on D11/D12/D13. One radio is owned
 * by this provider. The RC522 and 74HC595 examples reuse these pins. */

/* Start one-byte TX with the staged address, initially A1 B2 C3 D4 E5. */
int clnrf24begin(int channel);
/* Stage one address octet (index 0..4, in SPI register order). The change
 * takes effect at the next successful begin, configure, OpenTx or OpenPipe. */
int clnrf24addressbyte(int index, int value);
/* Apply the staged address, channel (0..125), and fixed payload size (1..32).
 * After success the radio is in standby/TX and the TX buffer is zero-filled. */
int clnrf24configure(int channel, int size);
/* Configure optional pipe-0 ACK before entering RX. */
int clnrf24autoack(int enabled, int retries, int delay_us);
/* Enable (1) or disable (0) variable lengths in standby, after enabling ACK. */
int clnrf24dynamic(int enabled);
/* Set RX (1) or return to standby/TX (0). */
int clnrf24listen(int enabled);
/* One-byte convenience sends directly, independent of the staging buffer. */
int clnrf24send(int value);
/* Set one byte in the TX staging buffer and send the configured length. */
int clnrf24write(int index, int value);
int clnrf24transmit(void);
/* Send an explicit 1..32-byte prefix of the staging buffer in dynamic mode. */
int clnrf24transmitbytes(int size);
/* Poll returns 1 for a packet, 0 for an empty FIFO, or a negative status.
 * Read the last successful poll with byte(index). A later poll invalidates
 * that result even if the FIFO is then empty. Byte indices start at zero. */
int clnrf24poll(void);
/* Length of the last successful poll, or 0 if no packet is staged. */
int clnrf24length(void);
int clnrf24byte(int index);

/* Configure in standby. OpenTx/OpenPipe use the staged address. Clear
 * unused RX pipes before listening. Address width is in bytes (3..5). */
int clnrf24addresswidth(int width);
int clnrf24opentx(void);
int clnrf24openpipe(int pipe);
int clnrf24closepipe(int pipe);
int clnrf24radio(int rate, int power, int crc);
/* ACK masks use bits 0..5. Set retries through autoack before applying
 * these masks. ack_payload/no_ack are 0 or 1. */
int clnrf24networkack(int ack_mask, int dynamic_mask, int ack_payload, int no_ack);
/* Queue the staged bytes as a reply on pipe. -7 means the TX FIFO is full. */
int clnrf24writeack(int pipe, int size);
int clnrf24transmitnoack(int size);
/* Pipe of the last successful poll (0..5), or -1 if no packet is staged.
 * With ACK payloads enabled, poll also reads a reply while in TX mode. */
int clnrf24pipe(void);

/* Queue a staged packet (0 for ACK, 1 for NO_ACK); -7 means full.
 * Use starttx to launch or retry, and txstatus to poll (0 pending,
 * 1 drained, -4 retries exhausted). Abort discards the remaining TX queue. */
int clnrf24queue(int size, int no_ack);
int clnrf24starttx(void);
int clnrf24txstatus(void);
int clnrf24aborttx(void);

/* Operations other than poll/byte return 0 on success. Negative results:
 * -1 for invalid arguments or mode, -2 for transport/readback failure,
 * -3 for TX timeout, -4 for MAX_RT, -6 for corrupt dynamic length.
 * TX success reports local transmission
 * with ACK off, or a peer's radio acknowledgement with ACK on. */

#endif
