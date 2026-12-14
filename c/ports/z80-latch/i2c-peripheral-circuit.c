/* SPDX-License-Identifier: MIT */
#include "board.h"
#include "i2c-transport.h"

#ifndef CRISP_LCD20_EXAMPLE
#define CRISP_LCD20_EXAMPLE
#endif
#define clcircuit peripheral_service
#include "../../core/i2c-peripheral-circuit.h"
#undef clcircuit

static int write_byte(void *context, int address, int value)
{
    unsigned char octet = (unsigned char)value;
    return exchange(context, address, &octet, 1, 0, 0);
}

static int read_byte(void *context, int address)
{
    unsigned char octet;
    int status = exchange(context, address, 0, 0, &octet, 1);
    return status ? status : octet;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!bus.exchange) {
        bus.exchange = exchange;
        bus.delay_ms = wait_ms;
        bytes.write_byte = write_byte;
        bytes.read_byte = read_byte;
    }
    return peripheral_service(service, a, b, c, d);
}
