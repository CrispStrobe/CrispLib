/* SPDX-License-Identifier: MIT */
#include "board.h"
#include "i2c-transport.h"

#define CRISP_OLED_EXTERNAL_BUS
static struct crisp_i2c_bus bus;
#define clcircuit oled_service
#include "../../core/oled-canvas-circuit.h"
#undef clcircuit

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!bus.exchange) {
        bus.exchange = exchange;
        bus.delay_ms = wait_ms;
    }
    return oled_service(service, a, b, c, d);
}
