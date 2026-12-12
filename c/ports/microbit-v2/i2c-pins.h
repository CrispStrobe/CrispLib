/* SPDX-License-Identifier: MIT */
#ifndef CRISP_MICROBIT_V2_I2C_PINS_H
#define CRISP_MICROBIT_V2_I2C_PINS_H

#include <stdint.h>
#include <crisp/i2c_gpio.h>

#define SCL 0
#define SDA 1

#define REG(address) (*(volatile uint32_t *)(uintptr_t)(address))
#define GPIO_OUTCLR REG(0x5000050cu)
#define GPIO_IN REG(0x50000510u)
#define GPIO_DIRSET REG(0x50000518u)
#define GPIO_DIRCLR REG(0x5000051cu)
#define GPIO_PIN_CNF(pin) REG(0x50000700u + 4u * (pin))
#define TIMER1_START REG(0x40009000u)
#define TIMER1_STOP REG(0x40009004u)
#define TIMER1_CLEAR REG(0x4000900cu)
#define TIMER1_CAPTURE REG(0x40009040u)
#define TIMER1_MODE REG(0x40009504u)
#define TIMER1_BITMODE REG(0x40009508u)
#define TIMER1_PRESCALER REG(0x40009510u)
#define TIMER1_CC0 REG(0x40009540u)

static unsigned long micros(void *context)
{
    (void)context;
    TIMER1_CAPTURE = 1;
    return TIMER1_CC0;
}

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
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, micros};
    GPIO_PIN_CNF(2) = 0;
    GPIO_PIN_CNF(3) = 0;
    GPIO_OUTCLR = pin_mask(SCL) | pin_mask(SDA);
    TIMER1_STOP = 1;
    TIMER1_MODE = 0;
    TIMER1_BITMODE = 3; /* 32-bit counter */
    TIMER1_PRESCALER = 4; /* 16 MHz / 16 */
    TIMER1_CLEAR = 1;
    TIMER1_START = 1;
    return crisp_i2c_gpio_bind(&gpio, bus, bytes);
}

#endif
