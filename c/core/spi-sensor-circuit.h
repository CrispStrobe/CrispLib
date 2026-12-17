/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#include <crisp/circuit_digital.h>
/* Shared compact Circuit services for the mixed SPI and I²C ROMs.
 * Ports supply the pin constants, bus state and bind_spi. */
#define CRISP_MEASURE_ADC
#define CRISP_MEASURE_LIGHT
#define CRISP_MEASURE_ANGLE
#include <crisp/circuit_measurements.h>
#include <crisp/circuit.h>
#include <crisp/circuit_devices.h>
#include <crisp/spi_peripherals.h>

#define I2C_PAIR (SCL * 128 + SDA)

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
        return a != SPI_CLOCK || b != SPI_MOSI ? -1 : bind_spi(&spi, c, d);
    case CL_CIRCUIT_MATRIX_INIT:
        return b || c || d ? -1 : crisp_max7219_init(&spi, a);
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_MATRIX_FILL:
        return b || c || d ? -1 : crisp_max7219_fill(&spi, a);
    case CL_CIRCUIT_MATRIX_WRITE:
        return c || d ? -1 : crisp_max7219_write(&spi, a, b);
#ifdef CRISP_MAX7219_PAIR
    case CL_CIRCUIT_MATRIX_PAIR_INIT:
        return c || d ? -1 : crisp_max7219_pair_init(&spi, a, b);
    case CL_CIRCUIT_MATRIX_PAIR_WRITE:
        return d ? -1 : crisp_max7219_pair_write(&spi, a, b, c);
#endif
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&spi, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : crisp_mcp3008_read(&spi, a, b);
    case CL_CIRCUIT_LIGHT_LUX_PART:
        return crisp_circuit_lux_part(lux, lux_ready, a, b, c, d);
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
        if (a != SCL || b != SDA || (d && service != CL_CIRCUIT_ANGLE_VALUE))
            return -1;
    }

    switch (service) {
    case CL_CIRCUIT_LIGHT_START:
        return crisp_bh1750_start(&i2c, c);
    case CL_CIRCUIT_LIGHT_READ:
        status = crisp_bh1750_lux(&i2c, c, &lux);
        lux_ready = status == 0;
        return status;
    case CL_CIRCUIT_ANGLE_VALUE:
        return crisp_angle_value(&i2c, c, d);
    case CL_CIRCUIT_ANGLE_READ:
        return d ? -1 : crisp_as5600_read(&i2c, c);
    case CL_CIRCUIT_OLED_INIT:
        return crisp_ssd1306_init(&i2c, c);
    default:
        return -1;
    }
}
