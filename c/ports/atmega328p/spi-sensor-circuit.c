/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"
#include "spi-pins.h"

static struct crisp_i2c_bus i2c;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

int crisp_atmega328p_circuit_init(void)
{
    static struct crisp_i2c_byte_bus bytes;
    init_spi(SELECTS);
    spi.transfer = 0;
    lux_ready = 0;
    return bind_i2c(&i2c, &bytes);
}

#include "../../core/spi-sensor-circuit.h"
