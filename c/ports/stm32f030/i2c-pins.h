/* SPDX-License-Identifier: MIT */
#include <stdint.h>
#include <crisp/i2c_gpio.h>

#include "stm32-registers.h"

#define SCL 0
#define SDA 1

static uint16_t last_count;
static unsigned long elapsed_us;

static unsigned long micros(void *context)
{
    uint16_t count = (uint16_t)TIM14_COUNT;
    (void)context;
    elapsed_us += (uint16_t)(count - last_count);
    last_count = count;
    return elapsed_us;
}

static void output(int pin, int enabled)
{
    unsigned int offset = 2U * (unsigned int)pin;
    GPIO_MODE = (GPIO_MODE & ~(3UL << offset)) | ((unsigned long)enabled << offset);
}

static void drive_low(void *context, int pin, int low)
{
    (void)context;
    /* The output latch remains low. Input mode releases either bus line. */
    output(pin, low);
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (GPIO_INPUT & PIN(pin)) != 0;
}

static int bind_i2c(struct crisp_i2c_bus *bus, struct crisp_i2c_byte_bus *bytes)
{
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, micros};
    TIM14 = 0;
    TIM14_PRESCALE = STM32_TIM14_PSC;
    TIM14_EVENT = 1;
    TIM14_COUNT = 0;
    last_count = 0;
    elapsed_us = 0;
    TIM14 = 1;
    return crisp_i2c_gpio_bind(&gpio, bus, bytes);
}
