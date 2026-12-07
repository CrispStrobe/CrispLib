/* SPDX-License-Identifier: MIT */
/* RP2040 datasheet: SIO, IO_BANK0, PADS_BANK0, TIMER. */
#include <crisp/rp2040_spi.h>

#define MMIO(address) (*(volatile unsigned long *)(address))
#define GPIO_IN MMIO(0xd0000004UL)
#define GPIO_OUT_SET MMIO(0xd0000014UL)
#define GPIO_OUT_CLR MMIO(0xd0000018UL)
#define GPIO_OE_SET MMIO(0xd0000024UL)
#define GPIO_OE_CLR MMIO(0xd0000028UL)
#define GPIO_CTRL(pin) MMIO(0x40014004UL + 8UL * (pin))
#define PADS_GPIO(pin) MMIO(0x4001c004UL + 4UL * (pin))
#define TIMER_LOW MMIO(0x40054028UL)
#define PADS_OUTPUT_DISABLE (1UL << 7)
#define PADS_INPUT_ENABLE (1UL << 6)
#define PADS_PULLS ((1UL << 3) | (1UL << 2))
#define GPIO_FUNC_SIO 5
#define HALF_PERIOD_US 2UL

static int usable(int pin)
{
    return (pin >= 0 && pin <= 22) || (pin >= 26 && pin <= 28);
}

static void wait_half_period(void)
{
    unsigned long start = TIMER_LOW;
    while (TIMER_LOW - start < HALF_PERIOD_US) {}
}

static void init_pin(int pin, int output, int high)
{
    unsigned long mask = 1UL << pin;
    GPIO_OE_CLR = mask;
    if (high)
        GPIO_OUT_SET = mask;
    else
        GPIO_OUT_CLR = mask;
    PADS_GPIO(pin) = (PADS_GPIO(pin) & ~(PADS_OUTPUT_DISABLE | PADS_PULLS)) | PADS_INPUT_ENABLE;
    GPIO_CTRL(pin) = GPIO_FUNC_SIO;
    if (output)
        GPIO_OE_SET = mask;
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
    if (!pins || !bus || !usable(clock) || !usable(mosi) || !usable(select) ||
        (miso != CRISP_RP2040_SPI_NO_MISO && !usable(miso)) ||
        clock == mosi || clock == select || mosi == select ||
        miso == clock || miso == mosi || miso == select)
        return -1;
    init_pin(select, 1, 1);
    init_pin(clock, 1, 0);
    init_pin(mosi, 1, 0);
    if (miso != CRISP_RP2040_SPI_NO_MISO)
        init_pin(miso, 0, 0);
    pins->clock = clock;
    pins->mosi = mosi;
    pins->select = select;
    pins->miso = miso;
    bus->context = pins;
    bus->transfer = transfer;
    return 0;
}
