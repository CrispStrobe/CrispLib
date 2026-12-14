/* SPDX-License-Identifier: MIT */
/* RP2040 RESETS, XOSC, CLOCKS, WATCHDOG, TIMER, PADS_BANK0 and SIO. */
#include <crisp/rp2040_i2c.h>
#include "circuit_backend.h"

#include "gpio_mmio.h"

#ifdef CRISP_RP2350_ACK
int crisp_rp2040_clock_init(void)
{
    /* The RP2350 SDK host configures the clocks before entering ACK. */
    return 0;
}
#else
static int wait_for(volatile unsigned long *reg, unsigned long mask)
{
    unsigned long attempts = 100000UL;
    while (attempts--) {
        if ((*reg & mask) == mask)
            return 0;
    }
    return -1;
}

int crisp_rp2040_clock_init(void)
{
    const unsigned long resets = (1UL << 5) | (1UL << 8) | (1UL << 21);
    MMIO(0x4000f000UL) = resets;
    if (wait_for(&MMIO(0x4000c008UL), resets))
        return CRISP_I2C_GPIO_TIMEOUT;
    /* Pico's 12 MHz crystal supplies clk_ref. The watchdog divides by 12
     * for the timer's microsecond timebase. clk_sys is platform-owned. */
    MMIO(0x4002400cUL) = 47;
    MMIO(0x40024000UL) = 0x00fabaa0UL;
    if (wait_for(&MMIO(0x40024004UL), 1UL << 31))
        return CRISP_I2C_GPIO_TIMEOUT;
    MMIO(0x40008030UL) = 2;
    if (wait_for(&MMIO(0x40008038UL), 1UL << 2))
        return CRISP_I2C_GPIO_TIMEOUT;
    MMIO(0x4005802cUL) = (1UL << 9) | 12UL;
    return 0;
}
#endif

static void drive_low(void *context, int pin, int low)
{
    (void)context;
    if (low) GPIO_OE_SET = 1UL << pin;
    else GPIO_OE_CLR = 1UL << pin;
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (GPIO_IN & (1UL << pin)) != 0;
}

static unsigned long micros(void *context)
{
    (void)context;
    return TIMER_LOW;
}

int crisp_rp2040_i2c_init(struct crisp_i2c_gpio *gpio, int scl, int sda,
    struct crisp_i2c_bus *bus, struct crisp_i2c_byte_bus *byte_bus)
{
    if (!gpio || !bus || !byte_bus || !rp2040_gpio_usable(scl) || !rp2040_gpio_usable(sda) || scl == sda)
        return CRISP_I2C_GPIO_INVALID;
    if (crisp_rp2040_clock_init())
        return CRISP_I2C_GPIO_TIMEOUT;
    rp2040_gpio_init(scl, 0, 0);
    rp2040_gpio_init(sda, 0, 0);
    gpio->context = 0;
    gpio->scl = scl;
    gpio->sda = sda;
    gpio->drive_low = drive_low;
    gpio->read = read_pin;
    gpio->micros = micros;
    return crisp_i2c_gpio_bind(gpio, bus, byte_bus);
}
