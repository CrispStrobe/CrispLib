/* SPDX-License-Identifier: MIT */
#include <stdint.h>
#include <crisp/i2c_gpio.h>
#include <crisp/spi_peripherals.h>

#include "stm32-registers.h"

#define SCL 0
#define SDA 1
#include "spi-pins.h"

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

static struct crisp_i2c_bus i2c;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

int crisp_stm32f030_circuit_init(void)
{
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, micros};
    static struct crisp_i2c_byte_bus bytes;
    STM32_GPIO_CLOCK |= STM32_GPIO_CLOCK_MASK;
    STM32_TIMER_CLOCK |= STM32_TIMER_CLOCK_MASK;
    GPIO_SET_RESET = PIN(MATRIX_SELECT) | PIN(ADC_SELECT) |
        PIN(SCL + 16) | PIN(SDA + 16) | PIN(SPI_CLOCK + 16) | PIN(SPI_MOSI + 16);
    output(SCL, 0);
    output(SDA, 0);
    output(SPI_MISO, 0);
    output(SPI_CLOCK, 1);
    output(SPI_MOSI, 1);
    output(MATRIX_SELECT, 1);
    output(ADC_SELECT, 1);
    TIM14 = 0;
    TIM14_PRESCALE = STM32_TIM14_PSC;
    TIM14_EVENT = 1;
    TIM14_COUNT = 0;
    last_count = 0;
    elapsed_us = 0;
    TIM14 = 1;
    spi.transfer = 0;
    lux_ready = 0;
    return crisp_i2c_gpio_bind(&gpio, &i2c, &bytes);
}

#include "../../core/spi-sensor-circuit.h"
