/* SPDX-License-Identifier: MIT */
#include "board.h"

#define clcircuit sensor_service
#include "../../core/i2c-snapshot-circuit.h"
#undef clcircuit

#include "i2c-transport.h"

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!bus.exchange) {
        bus.exchange = exchange;
        bus.delay_ms = wait_ms;
    }
    return sensor_service(service, a, b, c, d);
}
