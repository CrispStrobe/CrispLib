/* SPDX-License-Identifier: MIT */
#ifndef CRISP_ATMEGA328P_SPI_PINS_H
#define CRISP_ATMEGA328P_SPI_PINS_H

#include <avr/io.h>
#include <crisp/spi_peripherals.h>

#define SPI_CLOCK 13
#define SPI_MOSI 11
#ifndef CRISP_AVR_SPI_TICKS
#define CRISP_AVR_SPI_TICKS 4U
#endif
#define SELECTS (_BV(PB1) | _BV(PB2))
#define CLOCK _BV(PB5)
#define MOSI _BV(PB3)
#define MISO _BV(PB4)

struct spi_target {
    unsigned char select;
    int readable;
};

static struct spi_target matrix = {_BV(PB2), 0}, adc_target = {_BV(PB1), 1};

static void pause_spi(void)
{
    unsigned start = TCNT1;
    while ((unsigned)(TCNT1 - start) < CRISP_AVR_SPI_TICKS) {}
}

static int transfer(void *context, const unsigned char *output,
    unsigned char *input, int count)
{
    const struct spi_target *target = context;
    unsigned char mask, byte;
    int i, bit;
    if (!output || count <= 0 || count > 255 || (input && !target->readable))
        return -1;
    PORTB &= (unsigned char)~target->select;
    for (i = 0; i < count; ++i) {
        byte = output[i];
        mask = 0;
        for (bit = 0; bit < 8; ++bit) {
            if (byte & 128)
                PORTB |= MOSI;
            else
                PORTB &= (unsigned char)~MOSI;
            byte <<= 1;
            pause_spi();
            PORTB |= CLOCK;
            pause_spi();
            mask = (unsigned char)((mask << 1) | ((PINB & MISO) != 0));
            PORTB &= (unsigned char)~CLOCK;
        }
        if (input)
            input[i] = mask;
    }
    pause_spi();
    PORTB |= target->select;
    pause_spi();
    return 0;
}

static int bind_spi(struct crisp_spi_bus *bus, int select, int miso)
{
    if (!((select == 10 && miso == 127) || (select == 9 && miso == 12)))
        return -1;
    bus->context = select == 10 ? &matrix : &adc_target;
    bus->transfer = transfer;
    return 0;
}


static void init_spi(unsigned char selects)
{
    PORTB = (PORTB & (unsigned char)~(CLOCK | MOSI | MISO)) | selects;
    DDRB = (DDRB & (unsigned char)~MISO) | selects | CLOCK | MOSI;
}

#endif
