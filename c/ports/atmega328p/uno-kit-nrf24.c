/* SPDX-License-Identifier: MIT */
#include <crisp/nrf24.h>
#include <crisp/uno_kit_nrf24.h>
#include "uno-kit-spi.h"

#define PAYLOAD_MAX 32

static struct crisp_nrf24 radio;
static unsigned char address[5] = {0xa1, 0xb2, 0xc3, 0xd4, 0xe5};
static unsigned char tx[PAYLOAD_MAX];
static unsigned char rx[PAYLOAD_MAX];
static int received;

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
    radio.delay_us = uno_kit_spi_delay_us;
    received = 0;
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

int clnrf24dynamic(int enabled)
{
    int status = crisp_nrf24_set_dynamic_payloads(&radio, enabled);
    if (status != -1) received = 0;
    return status;
}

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
    if (!radio.payload_size || index < 0 ||
            index >= (radio.dynamic_payloads ? PAYLOAD_MAX : radio.payload_size) || !is_byte(value))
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
    if (radio.dynamic_payloads) {
        status = crisp_nrf24_receive_dynamic(&radio, rx, PAYLOAD_MAX);
        if (status > 0) {
            received = status;
            return 1;
        }
        return status;
    }
    status = crisp_nrf24_receive(&radio, rx, radio.payload_size);
    if (status == 1) received = radio.payload_size;
    return status;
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
