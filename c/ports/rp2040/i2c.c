/* SPDX-License-Identifier: MIT */
#include <crisp/rp2040_i2c.h>
#include <hardware/gpio.h>
#include <hardware/timer.h>
#include "circuit_backend.h"

int crisp_rp2040_clock_init(void)
{
    /* Pico SDK startup provides SIO and the microsecond timer. */
    return 0;
}

static void drive_low(void *context, int pin, int low)
{
    (void)context;
    gpio_set_dir((unsigned)pin, low != 0);
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return gpio_get((unsigned)pin) ? 1 : 0;
}

static unsigned long micros(void *context)
{
    (void)context;
    return time_us_32();
}

static int gpio_valid(int pin)
{
    return (pin >= 0 && pin <= 22) || (pin >= 26 && pin <= 28);
}

static void init_pin(int pin)
{
    gpio_init((unsigned)pin);
    gpio_disable_pulls((unsigned)pin);
    gpio_put((unsigned)pin, false);
}

int crisp_rp2040_i2c_init(struct crisp_i2c_gpio *gpio, int scl, int sda,
    struct crisp_i2c_bus *bus, struct crisp_i2c_byte_bus *byte_bus)
{
    if (!gpio || !bus || !byte_bus || !gpio_valid(scl) || !gpio_valid(sda) || scl == sda)
        return CRISP_I2C_GPIO_INVALID;
    init_pin(scl);
    init_pin(sda);
    gpio->context = 0;
    gpio->scl = scl;
    gpio->sda = sda;
    gpio->drive_low = drive_low;
    gpio->read = read_pin;
    gpio->micros = micros;
    return crisp_i2c_gpio_bind(gpio, bus, byte_bus);
}
