/* SPDX-License-Identifier: MIT */
#ifndef CRISP_I2C_SENSORS_H
#define CRISP_I2C_SENSORS_H

#include <crisp/i2c_peripherals.h>

enum crisp_sensor_kind {
    CRISP_SENSOR_TCS34725 = 1,
    CRISP_SENSOR_INA219,
    CRISP_SENSOR_MPU6050,
    CRISP_SENSOR_VEML7700,
    CRISP_SENSOR_SGP30
};

enum crisp_sensor_status {
    CRISP_SENSOR_INVALID = -1,
    CRISP_SENSOR_WRONG_ID = -7,
    CRISP_SENSOR_NOT_READY = -8,
    CRISP_SENSOR_BAD_CRC = -9
};

struct crisp_sensor_sample {
    unsigned short words[7];
    int count;
    int kind;
};

/* Initialize a named sensor on a caller-owned bus. SGP30 raw acquisition
 * requires no initialization command; call crisp_sensor_read() directly. */
int crisp_sensor_init(const struct crisp_i2c_bus *, int kind, int address);

/* One sample per call; clear count on failure. Output words preserve the
 * device's original 16 bits, including signed two's-complement fields. */
int crisp_sensor_read(const struct crisp_i2c_bus *, int kind, int address,
    struct crisp_sensor_sample *);

/* Return a cached field octet, where byte 0 is low and byte 1 is high. */
int crisp_sensor_byte(const struct crisp_sensor_sample *, int field, int byte);

/* Converted INA219 snapshot: 0=bus mV, 1=shunt 0.1 mV, 2=current mA, 3=power mW.
 * Signed results reserve -32768 for invalid samples or overflow. */
int crisp_ina219_value(const struct crisp_sensor_sample *, int field, int shunt_milliohms);

/* Physical-unit result from a typed cached sample. */
int crisp_sensor_value(const struct crisp_sensor_sample *, int kind, int field, int view);

#endif
