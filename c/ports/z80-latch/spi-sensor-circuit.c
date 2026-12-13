/* SPDX-License-Identifier: MIT */
#include "board.h"
#include <crisp/i2c_gpio.h>
#include <crisp/spi_peripherals.h>

#include "spi-latch.h"

static unsigned long poll_time;

static void drive_low(void *context, int pin, int low)
{
    unsigned mask = pin == SCL ? 32U : 16U;
    (void)context;
    latch = low ? latch | mask : latch & ~mask;
    crisp_latch_write(latch);
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (crisp_latch_read() & (pin == SCL ? 2 : 1)) != 0;
}

/* This counter is local to the bounded bus poll on the fixed 7.3728 MHz
 * route. Device delays use the separate millisecond loop. */
static unsigned long poll_micros(void *context)
{
    (void)context;
    return poll_time += 8;
}

static struct crisp_i2c_bus i2c;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

#define clcircuit circuit_service
#include "../../core/spi-sensor-circuit.h"
#undef clcircuit

static int initialize(void)
{
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, poll_micros};
    static struct crisp_i2c_byte_bus bytes;
    int status;
    latch = SELECTS_IDLE;
    crisp_latch_write(latch);
    status = crisp_i2c_gpio_bind(&gpio, &i2c, &bytes);
    if (!status) i2c.delay_ms = wait_ms;
    return status;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!i2c.exchange && initialize()) return -1;
    return circuit_service(service, a, b, c, d);
}

void clbcircuit(int *result, const int *d, const int *c, const int *b,
    const int *a, const int *service)
{
    *result = clcircuit(*service, *a, *b, *c, *d);
}
