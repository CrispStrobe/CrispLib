/* SPDX-License-Identifier: MIT */
#ifndef CRISP_MICROBIT_V2_SPI_PINS_H
#define CRISP_MICROBIT_V2_SPI_PINS_H

#include <crisp/spi_peripherals.h>
#include "timer1.h"

#define SPI_CLOCK 13
#define SPI_MOSI 15
#define SPI_MISO 14
#define MATRIX_SELECT 12
#define ADC_SELECT 16

#define GPIO0 0x50000000u
#define GPIO1 0x50000300u
#define OUT_SET 0x508u
#define OUT_CLEAR 0x50cu
#define DIR_SET 0x518u
#define DIR_CLEAR 0x51cu
#define PIN_CONFIG 0x700u

struct spi_pin {
    uint32_t port;
    unsigned number;
};

static const struct spi_pin clock = {GPIO0, 17};
static const struct spi_pin mosi = {GPIO0, 13};
static const struct spi_pin miso = {GPIO0, 1};
static const struct spi_pin matrix = {GPIO0, 12};
static const struct spi_pin adc = {GPIO1, 2};

static void spi_write_pin(const struct spi_pin *pin, int high)
{
    REG(pin->port + (high ? OUT_SET : OUT_CLEAR)) = 1u << pin->number;
}

static void spi_init_pin(const struct spi_pin *pin, int output, int high)
{
    REG(pin->port + PIN_CONFIG + 4u * pin->number) = 0;
    spi_write_pin(pin, high);
    REG(pin->port + (output ? DIR_SET : DIR_CLEAR)) = 1u << pin->number;
}

static void spi_pause(void)
{
    const unsigned long start = microbit_micros(0);
    while (microbit_micros(0) - start < 3u) {}
}

static int transfer(void *context, const unsigned char *output, unsigned char *input, int count)
{
    const struct spi_pin *select = context;
    int i;
    if (!output || count <= 0 || count > 255 || (input && select != &adc))
        return -1;

    spi_write_pin(select, 0);
    for (i = 0; i < count; ++i) {
        unsigned mask, received = 0;
        for (mask = 128; mask != 0; mask >>= 1) {
            spi_write_pin(&mosi, output[i] & mask);
            spi_pause();
            spi_write_pin(&clock, 1);
            spi_pause();
            if (input)
                received = (received << 1) | ((REG(GPIO0 + 0x510u) >> miso.number) & 1u);
            spi_write_pin(&clock, 0);
        }
        if (input)
            input[i] = (unsigned char)received;
    }
    spi_pause();
    spi_write_pin(select, 1);
    spi_pause();
    return 0;
}

static int bind_spi(struct crisp_spi_bus *bus, int select, int input)
{
    if (select == MATRIX_SELECT && input == 127)
        bus->context = (void *)&matrix;
    else if (select == ADC_SELECT && input == SPI_MISO)
        bus->context = (void *)&adc;
    else
        return -1;
    bus->transfer = transfer;
    return 0;
}

#endif
