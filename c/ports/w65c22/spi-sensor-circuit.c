/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>
#include <crisp/w65c22_spi.h>

#define SCL 14
#define SDA 15
#define SPI_CLOCK 8
#define SPI_MOSI 9
static struct crisp_i2c_bus i2c;
static struct crisp_i2c_byte_bus bytes;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

int crisp_w65c22_i2c_circuit_init(void)
{
    lux_ready = 0;
    spi.transfer = 0;
    return crisp_w65c22_i2c_bind(&i2c, &bytes);
}

#define bind_spi crisp_w65c22_spi_bind
#include "../../core/spi-sensor-circuit.h"
