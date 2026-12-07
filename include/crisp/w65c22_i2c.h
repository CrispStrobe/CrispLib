/* SPDX-License-Identifier: MIT */
#ifndef CRISP_W65C22_I2C_H
#define CRISP_W65C22_I2C_H

#include <crisp/i2c_gpio.h>

/* Bind the 1 MHz VIA's PB6 (SCL), PB7 (SDA) and Timer 2. This
 * provider owns port B. Both bus wires require external pull-ups.
 * Use the bound interfaces from foreground code only. */
int crisp_w65c22_i2c_bind(struct crisp_i2c_bus *, struct crisp_i2c_byte_bus *);

/* Initialize the standalone Circuit I²C service provider. */
int crisp_w65c22_i2c_circuit_init(void);

#endif
