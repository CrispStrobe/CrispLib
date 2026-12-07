/* SPDX-License-Identifier: MIT */
/* RP2040 datasheet: SIO, IO_BANK0, PADS_BANK0, TIMER. */
#include <crisp/rp2040_spi.h>

#include "gpio_mmio.h"

#define HALF_PERIOD_US 2UL

static void wait_half_period(void)
{
    unsigned long start = TIMER_LOW;
    while (TIMER_LOW - start < HALF_PERIOD_US) {}
}

static int transfer(void *context, const unsigned char *output,
    unsigned char *input, int count)
{
    const struct crisp_rp2040_spi *pins = context;
    unsigned long clock = 1UL << pins->clock;
    unsigned long mosi = 1UL << pins->mosi;
    unsigned long select = 1UL << pins->select;
    unsigned long miso = 0;
    int i, mask, byte;

    if (!output || count <= 0 || count > 255 || (input && pins->miso == CRISP_RP2040_SPI_NO_MISO))
        return -1;
    if (input)
        miso = 1UL << pins->miso;

    GPIO_OUT_CLR = select;
    for (i = 0; i < count; ++i) {
        byte = 0;
        for (mask = 128; mask; mask >>= 1) {
            if (output[i] & mask)
                GPIO_OUT_SET = mosi;
            else
                GPIO_OUT_CLR = mosi;
            wait_half_period();
            GPIO_OUT_SET = clock;
            wait_half_period();
            if (input)
                byte = byte * 2 + ((GPIO_IN & miso) != 0);
            GPIO_OUT_CLR = clock;
        }
        if (input)
            input[i] = (unsigned char)byte;
    }
    wait_half_period();
    GPIO_OUT_SET = select;
    wait_half_period();
    return 0;
}

int crisp_rp2040_spi_bind(struct crisp_rp2040_spi *pins, struct crisp_spi_bus *bus,
    int clock, int mosi, int select, int miso)
{
    if (!pins || !bus || !rp2040_gpio_usable(clock) || !rp2040_gpio_usable(mosi) || !rp2040_gpio_usable(select) ||
        (miso != CRISP_RP2040_SPI_NO_MISO && !rp2040_gpio_usable(miso)) ||
        clock == mosi || clock == select || mosi == select ||
        miso == clock || miso == mosi || miso == select)
        return -1;
    rp2040_gpio_init(select, 1, 1);
    rp2040_gpio_init(clock, 1, 0);
    rp2040_gpio_init(mosi, 1, 0);
    if (miso != CRISP_RP2040_SPI_NO_MISO)
        rp2040_gpio_init(miso, 0, 0);
    pins->clock = clock;
    pins->mosi = mosi;
    pins->select = select;
    pins->miso = miso;
    bus->context = pins;
    bus->transfer = transfer;
    return 0;
}
