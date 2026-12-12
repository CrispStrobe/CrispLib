/* SPDX-License-Identifier: MIT */
#ifndef CRISP_ATMEGA328P_I2C_PINS_H
#define CRISP_ATMEGA328P_I2C_PINS_H

#include <avr/io.h>
#include <crisp/i2c_gpio.h>

#if F_CPU != 16000000UL
#error "The ATmega328P Circuit provider requires a 16 MHz clock."
#endif

#define SCL 19
#define SDA 18
static unsigned previous_ticks;
static unsigned long elapsed_us;

static unsigned long micros(void *context)
{
    unsigned ticks = TCNT1;
    unsigned delta = ticks - previous_ticks;
    (void)context;
    elapsed_us += delta / 2;
    previous_ticks += delta & ~1U;
    return elapsed_us;
}

static void drive_low(void *context, int pin, int low)
{
    unsigned char mask = pin == SCL ? _BV(PC5) : _BV(PC4);
    (void)context;
    if (low)
        DDRC |= mask;
    else
        DDRC &= (unsigned char)~mask;
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (PINC & (pin == SCL ? _BV(PC5) : _BV(PC4))) != 0;
}

/* Foreground I²C owns A4, A5 and the Timer 1 timebase. */
static int bind_i2c(struct crisp_i2c_bus *bus, struct crisp_i2c_byte_bus *bytes)
{
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, micros};
    const unsigned char i2c_pins = _BV(PC4) | _BV(PC5);

    DDRC &= (unsigned char)~i2c_pins;
    PORTC &= (unsigned char)~i2c_pins;
    TCCR1A = 0;
    TCCR1B = 0;
    TCNT1 = 0;
    TCCR1B = _BV(CS11);
    previous_ticks = elapsed_us = 0;
    return crisp_i2c_gpio_bind(&gpio, bus, bytes);
}

#endif
