/* SPDX-License-Identifier: MIT */
#ifndef CRISP_I2C_GPIO_H
#define CRISP_I2C_GPIO_H

#include <crisp/i2c_peripherals.h>
#include <crisp/pcf8574.h>

enum crisp_i2c_gpio_status {
    CRISP_I2C_GPIO_INVALID = -1,
    CRISP_I2C_GPIO_TIMEOUT = -2,
    CRISP_I2C_GPIO_NACK = -3
};

/* Single-controller Standard-mode bus with external pull-ups. The board
 * callbacks own two GPIOs. drive_low(..., 0) releases the pin to high-Z.
 * read returns 0/1. micros advances in microseconds and wraps at ULONG_MAX. */
struct crisp_i2c_gpio {
    void *context;
    int scl;
    int sda;
    void (*drive_low)(void *, int pin, int low);
    int (*read)(void *, int pin);
    unsigned long (*micros)(void *);
};

/* Initialize both existing bus interfaces with the same GPIO transport.
 * The GPIO configuration must stay valid for the lifetime of those buses. */
int crisp_i2c_gpio_bind(struct crisp_i2c_gpio *, struct crisp_i2c_bus *,
    struct crisp_i2c_byte_bus *);

#endif
