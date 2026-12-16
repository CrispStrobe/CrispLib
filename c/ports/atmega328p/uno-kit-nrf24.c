/* SPDX-License-Identifier: MIT */
#include <crisp/nrf24.h>
#include <crisp/uno_kit_nrf24.h>
#include "uno-kit-spi.h"
#ifdef CRISP_NRF24_ACK_QUEUE
#define CRISP_NRF24_ACK_LEGACY
#endif

#define PAYLOAD_MAX 32

static struct crisp_nrf24 radio;
static unsigned char address[5] = {0xa1, 0xb2, 0xc3, 0xd4, 0xe5};
static unsigned char tx[PAYLOAD_MAX];
static unsigned char rx[PAYLOAD_MAX];
static int received;
#ifndef CRISP_NRF24_ACK_LEGACY
static int received_pipe, ack_payloads;
#endif

static int set_ce(void *context, int level)
{
    (void)context;
    if (level) UNO_KIT_PORT_B |= UNO_KIT_AUX_PIN;
    else UNO_KIT_PORT_B &= (unsigned char)~UNO_KIT_AUX_PIN;
    return 0;
}

static int is_byte(int value)
{
    return value >= 0 && value <= 255;
}

int clnrf24addressbyte(int index, int value)
{
    if (index < 0 || index >= 5 || !is_byte(value)) return -1;
    address[index] = (unsigned char)value;
    return 0;
}

int clnrf24configure(int channel, int size)
{
    int i;
    if (channel < 0 || channel > 125 || size < 1 || size > PAYLOAD_MAX) return -1;

    uno_kit_spi_begin();
    radio.spi.context = 0;
    radio.spi.transfer = uno_kit_spi_transfer;
    radio.ce = set_ce;
    radio.delay_us = uno_kit_timer_wait_us;
    received = 0;
#ifndef CRISP_NRF24_ACK_LEGACY
    ack_payloads = 0;
#endif
    for (i = 0; i < PAYLOAD_MAX; ++i) tx[i] = 0;
    return crisp_nrf24_init(&radio, channel, address, size);
}

int clnrf24begin(int channel)
{
    return clnrf24configure(channel, 1);
}

int clnrf24autoack(int enabled, int retries, int delay_us)
{
    return crisp_nrf24_set_auto_ack(&radio, enabled, retries, delay_us);
}

#ifndef CRISP_NRF24_ACK_NETWORK
int clnrf24dynamic(int enabled)
{
    int status = crisp_nrf24_set_dynamic_payloads(&radio, enabled);
    if (status != -1) received = 0;
#ifndef CRISP_NRF24_ACK_LEGACY
    if (status == 0 && !enabled) ack_payloads = 0;
#endif
    return status;
}

#endif

int clnrf24listen(int enabled)
{
    if (enabled != 0 && enabled != 1) return -1;
    received = 0;
    return crisp_nrf24_listen(&radio, enabled);
}

int clnrf24send(int value)
{
    unsigned char byte = (unsigned char)value;
    if (!is_byte(value)) return -1;
    return crisp_nrf24_send(&radio, &byte, 1);
}

int clnrf24write(int index, int value)
{
    int limit = radio.dynamic_payloads ? PAYLOAD_MAX : radio.payload_size;
#ifndef CRISP_NRF24_ACK_LEGACY
    if (ack_payloads) limit = PAYLOAD_MAX;
#endif
    if (!radio.payload_size || index < 0 || index >= limit || !is_byte(value))
        return -1;
    tx[index] = (unsigned char)value;
    return 0;
}

int clnrf24transmit(void)
{
    return crisp_nrf24_send(&radio, tx, radio.payload_size);
}

int clnrf24transmitbytes(int size)
{
    if (!radio.dynamic_payloads) return -1;
    return crisp_nrf24_send(&radio, tx, size);
}

int clnrf24poll(void)
{
    int status;
    received = 0;
#ifdef CRISP_NRF24_ACK_LEGACY
    if (radio.dynamic_payloads)
        status = crisp_nrf24_receive_dynamic(&radio, rx, PAYLOAD_MAX);
    else {
        status = crisp_nrf24_receive(&radio, rx, radio.payload_size);
        if (status == 1) status = radio.payload_size;
    }
#else
    if (!radio.listening && !ack_payloads) return -1;
    status = crisp_nrf24_receive_from(&radio, rx, PAYLOAD_MAX, &received_pipe);
#endif
    if (status <= 0) return status;
    received = status;
    return 1;
}

int clnrf24length(void)
{
    return received;
}

int clnrf24byte(int index)
{
    if (index < 0 || index >= received) return -1;
    return rx[index];
}

#ifndef CRISP_NRF24_ACK_LEGACY
int clnrf24addresswidth(int width)
{
    return crisp_nrf24_address_width(&radio, width);
}

int clnrf24opentx(void)
{
    return crisp_nrf24_open_tx(&radio, address);
}

int clnrf24openpipe(int pipe)
{
    return crisp_nrf24_open_rx(&radio, pipe, address);
}

int clnrf24closepipe(int pipe)
{
    return crisp_nrf24_close_rx(&radio, pipe);
}

int clnrf24radio(int rate, int power, int crc)
{
    return crisp_nrf24_set_rf(&radio, rate, power, crc);
}

int clnrf24networkack(int ack_mask, int dynamic_mask, int ack_payload, int no_ack)
{
    int status = crisp_nrf24_network_ack(&radio, ack_mask, dynamic_mask, ack_payload, no_ack);
    if (status != -1) received = 0;
    if (status == 0) ack_payloads = ack_payload;
    return status;
}

int clnrf24writeack(int pipe, int size)
{
    return crisp_nrf24_write_ack(&radio, pipe, tx, size);
}

int clnrf24transmitnoack(int size)
{
    return crisp_nrf24_send_no_ack(&radio, tx, size);
}

int clnrf24pipe(void)
{
    return received ? received_pipe : -1;
}
#endif

#if !defined(CRISP_NRF24_ACK_NETWORK) && (!defined(CRISP_NRF24_ACK_LEGACY) || defined(CRISP_NRF24_ACK_QUEUE))
int clnrf24queue(int size, int no_ack)
{
    return crisp_nrf24_queue(&radio, tx, size, no_ack);
}

int clnrf24starttx(void)
{
    return crisp_nrf24_start_tx(&radio);
}

int clnrf24txstatus(void)
{
    return crisp_nrf24_tx_status(&radio);
}

int clnrf24aborttx(void)
{
    return crisp_nrf24_abort_tx(&radio);
}
#endif
