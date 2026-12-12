/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/i2c_gpio.h>
#include <crisp/spi_peripherals.h>

#if F_CPU != 16000000UL
#error "The ATmega328P Circuit provider requires a 16 MHz clock."
#endif

#define SCL 19
#define SDA 18
#define SPI_CLOCK 13
#define SPI_MOSI 11
#define SELECTS (_BV(PB1) | _BV(PB2))
#define CLOCK _BV(PB5)
#define MOSI _BV(PB3)
#define MISO _BV(PB4)
#define SPI_OUTPUTS (SELECTS | CLOCK | MOSI)

static unsigned previous_ticks;
static unsigned long elapsed_us;

static unsigned long micros(void *context)
{
    unsigned ticks = TCNT1;
    unsigned delta = ticks - previous_ticks;
    (void)context;
    elapsed_us += delta / 2;
    previous_ticks += delta & ~1U;
    return elapsed_us;
}

static void drive_low(void *context, int pin, int low)
{
    unsigned char mask = pin == SCL ? _BV(PC5) : _BV(PC4);
    (void)context;
    if (low)
        DDRC |= mask;
    else
        DDRC &= (unsigned char)~mask;
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (PINC & (pin == SCL ? _BV(PC5) : _BV(PC4))) != 0;
}

struct spi_target {
    unsigned char select;
    int readable;
};

static struct spi_target matrix = {_BV(PB2), 0}, adc_target = {_BV(PB1), 1};

static void pause_spi(void)
{
    unsigned start = TCNT1;
    while ((unsigned)(TCNT1 - start) < 4U) {}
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

static struct crisp_i2c_bus i2c;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

int crisp_atmega328p_circuit_init(void)
{
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, micros};
    static struct crisp_i2c_byte_bus bytes;
    const unsigned char i2c_pins = _BV(PC4) | _BV(PC5);
    PORTB = (PORTB & (unsigned char)~(SPI_OUTPUTS | MISO)) | SELECTS;
    DDRB = (DDRB & (unsigned char)~MISO) | SPI_OUTPUTS;
    DDRC &= (unsigned char)~i2c_pins;
    PORTC &= (unsigned char)~i2c_pins;
    TCCR1A = 0;
    TCCR1B = 0;
    TCNT1 = 0;
    TCCR1B = _BV(CS11);
    previous_ticks = elapsed_us = 0;
    spi.transfer = 0;
    lux_ready = 0;
    return crisp_i2c_gpio_bind(&gpio, &i2c, &bytes);
}

#include "../../core/spi-sensor-circuit.h"
