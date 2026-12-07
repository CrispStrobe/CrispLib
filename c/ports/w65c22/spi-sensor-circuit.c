/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/circuit_devices.h>
#include <crisp/w65c22_i2c.h>
#include <crisp/w65c22_spi.h>

#define SCL 14
#define SDA 15
#define I2C_PAIR (SCL * 128 + SDA)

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

int clcircuit(int service, int a, int b, int c, int d)
{
    int status;
    unsigned char octet;

    if (service == CL_CIRCUIT_LIGHT_START || service == CL_CIRCUIT_LIGHT_READ)
        lux_ready = 0;
    if (!i2c.exchange || a < 0 || b < 0 || c < 0 || d < 0)
        return -1;
    switch (service) {
    case CL_CIRCUIT_SPI_PINS:
        return a != 8 || b != 9 ? -1 : crisp_w65c22_spi_bind(&spi, c, d);
    case CL_CIRCUIT_MATRIX_INIT:
        return b || c || d ? -1 : crisp_max7219_init(&spi, a);
    case CL_CIRCUIT_MATRIX_WRITE:
        return c || d ? -1 : crisp_max7219_write(&spi, a, b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : crisp_mcp3008_read(&spi, a, b);
    case CL_CIRCUIT_LIGHT_BYTE:
        return !lux_ready || a > 1 || b || c || d ? -1 :
            (int)(a ? lux >> 8 : lux & 255U);
    case CL_CIRCUIT_WAIT:
        return b || c || d ? -1 : i2c.delay_ms(i2c.context, a);
    case CL_CIRCUIT_OLED_PUT:
        if (a != I2C_PAIR || d > 255)
            return -1;
        octet = (unsigned char)d;
        return crisp_ssd1306_page(&i2c, b, c / 128, c % 128, &octet, 1);
    default:
        if (a != SCL || b != SDA || d)
            return -1;
    }

    switch (service) {
    case CL_CIRCUIT_LIGHT_START:
        return crisp_bh1750_start(&i2c, c);
    case CL_CIRCUIT_LIGHT_READ:
        status = crisp_bh1750_lux(&i2c, c, &lux);
        lux_ready = status == 0;
        return status;
    case CL_CIRCUIT_ANGLE_READ:
        return crisp_as5600_read(&i2c, c);
    case CL_CIRCUIT_OLED_INIT:
        return crisp_ssd1306_init(&i2c, c);
    default:
        return -1;
    }
}
