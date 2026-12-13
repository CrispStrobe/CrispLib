/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"
#include <crisp/spi_peripherals.h>

#include "spi-pins.h"

static struct crisp_i2c_bus i2c;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

int crisp_microbit_i2c_init(void)
{
    static struct crisp_i2c_byte_bus bytes;
    spi_init_pin(&matrix, 1, 1);
    spi_init_pin(&adc, 1, 1);
    spi_init_pin(&clock, 1, 0);
    spi_init_pin(&mosi, 1, 0);
    spi_init_pin(&miso, 0, 0);
    spi.transfer = 0;
    lux_ready = 0;
    return bind_i2c(&i2c, &bytes);
}

#include "../../core/spi-sensor-circuit.h"
