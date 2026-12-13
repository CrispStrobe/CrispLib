/* SPDX-License-Identifier: MIT */
#ifndef CRISP_STM32_SPI_PINS_H
#define CRISP_STM32_SPI_PINS_H

#include <crisp/spi_peripherals.h>
#include "stm32-registers.h"

#define SPI_CLOCK 2
#define SPI_MOSI 3
#define SPI_MISO 4
#define MATRIX_SELECT 5
#define ADC_SELECT 6

static void spi_pause(void)
{
    uint16_t start = (uint16_t)TIM14_COUNT;
    while ((uint16_t)(TIM14_COUNT - start) < 3U) {}
}

struct spi_target {
    uint32_t select;
    uint32_t deselect;
    int readable;
};
static struct spi_target matrix = {PIN(MATRIX_SELECT + 16), PIN(MATRIX_SELECT), 0};
static struct spi_target adc = {PIN(ADC_SELECT + 16), PIN(ADC_SELECT), 1};

static int transfer(void *context, const unsigned char *output_bytes, unsigned char *input, int count)
{
    const struct spi_target *target = context;
    int i;
    unsigned mask;
    if (!output_bytes || count <= 0 || count > 255 || (input && !target->readable))
        return -1;
    GPIO_SET_RESET = target->select;
    for (i = 0; i < count; ++i) {
        unsigned send = output_bytes[i], receive = 0;
        for (mask = 128; mask != 0; mask >>= 1) {
            GPIO_SET_RESET = (send & mask) ? PIN(SPI_MOSI) : PIN(SPI_MOSI + 16);
            spi_pause();
            GPIO_SET_RESET = PIN(SPI_CLOCK);
            spi_pause();
            receive = (receive << 1) | ((GPIO_INPUT & PIN(SPI_MISO)) != 0);
            GPIO_SET_RESET = PIN(SPI_CLOCK + 16);
        }
        if (input)
            input[i] = (unsigned char)receive;
    }
    spi_pause();
    GPIO_SET_RESET = target->deselect;
    spi_pause();
    return 0;
}

static int bind_spi(struct crisp_spi_bus *bus, int select, int miso)
{
    if (!((select == MATRIX_SELECT && miso == 127) || (select == ADC_SELECT && miso == SPI_MISO)))
        return -1;
    bus->context = select == MATRIX_SELECT ? &matrix : &adc;
    bus->transfer = transfer;
    return 0;
}

#endif
