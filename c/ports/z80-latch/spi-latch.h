/* SPDX-License-Identifier: MIT */
#ifndef CRISP_Z80_SPI_LATCH_H
#define CRISP_Z80_SPI_LATCH_H
#include <crisp/spi_peripherals.h>

#define SPI_CLOCK 8
#define SPI_MOSI 9
#define SELECTS_IDLE 12
#define SPI_MAX_BYTES 255

extern void crisp_latch_write(int levels);
extern unsigned crisp_latch_read(void);
extern void crisp_z80_spi_frame(void);

static unsigned latch;
unsigned char crisp_z80_spi_buffer[SPI_MAX_BYTES];
unsigned char crisp_z80_spi_select, crisp_z80_spi_count;

struct target {
    unsigned char levels;
    int readable;
};
static struct target matrix = {8, 0}, adc = {4, 1};

static int transfer(void *context, const unsigned char *output,
    unsigned char *input, int count)
{
    const struct target *target = context;
    int i;
    if (!output || count <= 0 || count > SPI_MAX_BYTES || (input && !target->readable))
        return -1;
    for (i = 0; i < count; ++i) crisp_z80_spi_buffer[i] = output[i];
    crisp_z80_spi_select = target->levels;
    crisp_z80_spi_count = (unsigned char)count;
    /* The transfer routine releases the I2C outputs and leaves both selects high. */
    crisp_z80_spi_frame();
    latch = SELECTS_IDLE;
    if (input)
        for (i = 0; i < count; ++i) input[i] = crisp_z80_spi_buffer[i];
    return 0;
}

static int bind_spi(struct crisp_spi_bus *bus, int select, int miso)
{
    if (!((select == 10 && miso == 127) || (select == 11 && miso == 12)))
        return -1;
    bus->context = select == 10 ? &matrix : &adc;
    bus->transfer = transfer;
    return 0;
}

#endif
