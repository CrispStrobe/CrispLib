/* SPDX-License-Identifier: MIT */
/* RP2040 RESETS, XOSC, CLOCKS, WATCHDOG, TIMER, PADS_BANK0 and SIO. */
#include <crisp/rp2040_i2c.h>

#define PADS_OUTPUT_DISABLE (1UL << 7)
#define PADS_INPUT_ENABLE (1UL << 6)
#define PADS_PULLS ((1UL << 3) | (1UL << 2))
#define GPIO_FUNC_SIO 5
#define MMIO(address) (*(volatile unsigned long *)(address))
#define GPIO_OUT_CLR MMIO(0xd0000018UL)
#define GPIO_OE_SET MMIO(0xd0000024UL)
#define GPIO_OE_CLR MMIO(0xd0000028UL)
#define GPIO_IN MMIO(0xd0000004UL)
#define GPIO_CTRL(pin) MMIO(0x40014004UL + 8UL * (pin))
#define PADS_GPIO(pin) MMIO(0x4001c004UL + 4UL * (pin))

static int wait_for(volatile unsigned long *reg, unsigned long mask)
{
    unsigned long attempts = 100000UL;
    while (attempts--) {
        if ((*reg & mask) == mask)
            return 0;
    }
    return -1;
}

static int init_clock(void)
{
    const unsigned long resets = (1UL << 5) | (1UL << 8) | (1UL << 21);
    MMIO(0x4000f000UL) = resets;
    if (wait_for(&MMIO(0x4000c008UL), resets))
        return -1;
    /* Pico's 12 MHz crystal supplies clk_ref. The watchdog divides by 12
     * for the timer's microsecond timebase. clk_sys is platform-owned. */
    MMIO(0x4002400cUL) = 47;
    MMIO(0x40024000UL) = 0x00fabaa0UL;
    if (wait_for(&MMIO(0x40024004UL), 1UL << 31))
        return -1;
    MMIO(0x40008030UL) = 2;
    if (wait_for(&MMIO(0x40008038UL), 1UL << 2))
        return -1;
    MMIO(0x4005802cUL) = (1UL << 9) | 12UL;
    return 0;
}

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
    return MMIO(0x40054028UL);
}

static int gpio_valid(int pin)
{
    return (pin >= 0 && pin <= 22) || (pin >= 26 && pin <= 28);
}

static void init_pin(int pin)
{
    GPIO_OE_CLR = 1UL << pin;
    GPIO_OUT_CLR = 1UL << pin;
    PADS_GPIO(pin) = (PADS_GPIO(pin) & ~(PADS_OUTPUT_DISABLE | PADS_PULLS)) | PADS_INPUT_ENABLE;
    GPIO_CTRL(pin) = GPIO_FUNC_SIO;
}

int crisp_rp2040_i2c_init(struct crisp_i2c_gpio *gpio, int scl, int sda,
    struct crisp_i2c_bus *bus, struct crisp_i2c_byte_bus *byte_bus)
{
    if (!gpio || !bus || !byte_bus || !gpio_valid(scl) || !gpio_valid(sda) || scl == sda)
        return CRISP_I2C_GPIO_INVALID;
    if (init_clock())
        return CRISP_I2C_GPIO_TIMEOUT;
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
