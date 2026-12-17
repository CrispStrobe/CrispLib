/* SPDX-License-Identifier: MIT */
/* Include in a board provider that defines SCL and SDA. */
#include <crisp/circuit_measurements.h>
#include <crisp/circuit.h>
#include <crisp/i2c_gpio.h>
#include <crisp/i2c_sensors.h>

static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus bytes;
static struct crisp_sensor_sample sample;

int clcircuit(int service, int a, int b, int c, int d)
{
    /* A failed request must not expose bytes from the previous conversion. */
    if (service == CL_CIRCUIT_SENSOR_INIT || service == CL_CIRCUIT_SENSOR_READ)
        sample.count = 0;
    if (!bus.exchange)
        return service == CL_CIRCUIT_SENSOR_VALUE && a == CRISP_SENSOR_MPU6050 ?
            CRISP_MEASUREMENT_UNAVAILABLE : CRISP_I2C_GPIO_INVALID;

    switch (service) {
    case CL_CIRCUIT_WAIT:
        return b || c || d ? CRISP_I2C_GPIO_INVALID : bus.delay_ms(bus.context, a);
    case CL_CIRCUIT_SENSOR_VALUE:
        return d ? (a == CRISP_SENSOR_MPU6050 ? CRISP_MEASUREMENT_UNAVAILABLE : -1) :
            crisp_sensor_value(&sample, a, b, c);
    case CL_CIRCUIT_INA219_VALUE:
        return c || d ? CRISP_MEASUREMENT_UNAVAILABLE : crisp_ina219_value(&sample, a, b);
    case CL_CIRCUIT_SENSOR_BYTE:
        return c || d ? CRISP_I2C_GPIO_INVALID : crisp_sensor_byte(&sample, a, b);
    case CL_CIRCUIT_SENSOR_INIT:
    case CL_CIRCUIT_SENSOR_READ:
        if (a != SCL * 128 + SDA || d)
            return CRISP_I2C_GPIO_INVALID;
        if (service == CL_CIRCUIT_SENSOR_INIT)
            return crisp_sensor_init(&bus, c, b);
        return crisp_sensor_read(&bus, c, b, &sample);
    default:
        return CRISP_I2C_GPIO_INVALID;
    }
}
