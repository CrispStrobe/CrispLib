/* SPDX-License-Identifier: MIT */
#ifndef CRISP_RP2040_I2C_H
#define CRISP_RP2040_I2C_H
#include <crisp/i2c_gpio.h>

/* Pico SDK or bare backend. Use GP0..22 or GP26..28, leaving the firmware's
 * console and other applications' pins free. Fit external 3.3 V pull-ups. */
int crisp_rp2040_i2c_init(struct crisp_i2c_gpio *, int scl, int sda,
    struct crisp_i2c_bus *, struct crisp_i2c_byte_bus *);

/* Optional single-bus clcircuit provider (service 4 and services 8..35). */
int crisp_rp2040_i2c_circuit_init(int scl, int sda);

#endif
