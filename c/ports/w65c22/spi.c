/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_spi.h>
#include "spi-pins.h"

#ifndef CRISP_VIA_BASE
#define CRISP_VIA_BASE 0x6000U
#endif
#define PORT_B (*(volatile unsigned char *)CRISP_VIA_BASE)
#define DDR_B (*(volatile unsigned char *)(CRISP_VIA_BASE + 2))
#define AUXILIARY (*(volatile unsigned char *)(CRISP_VIA_BASE + 11))
#define SPI_MAX_BYTES 255

struct spi_target {
    unsigned char selected;
    int readable;
};

static struct spi_target matrix = {0x08, 0}, adc = {0x04, 1};
unsigned char crisp_via_spi_count, crisp_via_spi_selected;
unsigned char crisp_via_spi_tx, crisp_via_spi_rx;
unsigned char crisp_via_spi_buffer[SPI_MAX_BYTES];
extern void crisp_via_spi_transfer(void);

static int transfer(void *context, const unsigned char *output,
    unsigned char *input, int count)
{
    const struct spi_target *target = context;
    int i;
    if (!output || count <= 0 || count > SPI_MAX_BYTES || (input && !target->readable))
        return -1;
    crisp_via_spi_selected = target->selected;
    crisp_via_spi_count = (unsigned char)count;
    for (i = 0; i < count; ++i)
        crisp_via_spi_buffer[i] = output[i];
    crisp_via_spi_transfer();
    if (input)
        for (i = 0; i < count; ++i)
            input[i] = crisp_via_spi_buffer[i];
    return 0;
}

int crisp_w65c22_spi_bind(struct crisp_spi_bus *bus, int select, int miso)
{
    if (!bus || !((select == 10 && miso == 127) || (select == 11 && miso == 12)))
        return -1;
    AUXILIARY &= 0xfd;
    PORT_B = CRISP_VIA_SPI_IDLE;
    DDR_B = CRISP_VIA_SPI_OUTPUTS;
    bus->context = select == 10 ? &matrix : &adc;
    bus->transfer = transfer;
    return 0;
}
