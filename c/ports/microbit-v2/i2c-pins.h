/* SPDX-License-Identifier: MIT */
#ifndef CRISP_MICROBIT_V2_I2C_PINS_H
#define CRISP_MICROBIT_V2_I2C_PINS_H

#include <stdint.h>
#include <crisp/i2c_gpio.h>
#include "timer1.h"

#define SCL 0
#define SDA 1

#define GPIO_OUTCLR REG(0x5000050cu)
#define GPIO_IN REG(0x50000510u)
#define GPIO_DIRSET REG(0x50000518u)
#define GPIO_DIRCLR REG(0x5000051cu)
#define GPIO_PIN_CNF(pin) REG(0x50000700u + 4u * (pin))
static uint32_t pin_mask(int pin)
{
    /* The breakout's P0 and P1 are SoC pins P0.02 and P0.03. */
    return 1u << (pin == SCL ? 2 : 3);
}

static void drive_low(void *context, int pin, int low)
{
    (void)context;
    if (low)
        GPIO_DIRSET = pin_mask(pin);
    else
        GPIO_DIRCLR = pin_mask(pin);
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (GPIO_IN & pin_mask(pin)) != 0;
}

static int bind_i2c(struct crisp_i2c_bus *bus, struct crisp_i2c_byte_bus *bytes)
{
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, microbit_micros};
    GPIO_PIN_CNF(2) = 0;
    GPIO_PIN_CNF(3) = 0;
    GPIO_OUTCLR = pin_mask(SCL) | pin_mask(SDA);
    microbit_timer_start();
    return crisp_i2c_gpio_bind(&gpio, bus, bytes);
}

#endif
