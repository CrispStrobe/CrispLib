/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/i2c_sensors.h>
#include <crisp/w65c22_i2c.h>

static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus bytes;
static struct crisp_sensor_sample sample;

int crisp_w65c22_i2c_circuit_init(void)
{
    sample.count = 0;
    return crisp_w65c22_i2c_bind(&bus, &bytes);
}

int clcircuit(int service, int a, int b, int c, int d)
{
    /* A failed request must not expose bytes from the previous conversion. */
    if (service == CL_CIRCUIT_SENSOR_INIT || service == CL_CIRCUIT_SENSOR_READ)
        sample.count = 0;
    if (!bus.exchange)
        return CRISP_I2C_GPIO_INVALID;

    switch (service) {
    case CL_CIRCUIT_WAIT:
        return b || c || d ? CRISP_I2C_GPIO_INVALID : bus.delay_ms(bus.context, a);
    case CL_CIRCUIT_SENSOR_BYTE:
        return c || d ? CRISP_I2C_GPIO_INVALID : crisp_sensor_byte(&sample, a, b);
    case CL_CIRCUIT_SENSOR_INIT:
    case CL_CIRCUIT_SENSOR_READ:
        if (a != 14 * 128 + 15 || d)
            return CRISP_I2C_GPIO_INVALID;
        if (service == CL_CIRCUIT_SENSOR_INIT)
            return crisp_sensor_init(&bus, c, b);
        return crisp_sensor_read(&bus, c, b, &sample);
    default:
        return CRISP_I2C_GPIO_INVALID;
    }
}
