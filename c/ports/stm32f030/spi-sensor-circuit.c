/* SPDX-License-Identifier: MIT */
/* STM32F030F4, reset HSI at 8 MHz. Register map from ST RM0360. */
#include <stdint.h>
#include <crisp/i2c_gpio.h>
#include <crisp/spi_peripherals.h>

#define REG(address) (*(volatile uint32_t *)(address))
#define GPIO_MODE REG(0x48000000UL)
#define GPIO_INPUT REG(0x48000010UL)
#define GPIO_SET_RESET REG(0x48000018UL)
#define TIM14 REG(0x40002000UL)
#define TIM14_EVENT REG(0x40002014UL)
#define TIM14_COUNT REG(0x40002024UL)
#define TIM14_PRESCALE REG(0x40002028UL)
#define SCL 0
#define SDA 1
#define SPI_CLOCK 2
#define SPI_MOSI 3
#define SPI_MISO 4
#define MATRIX_SELECT 5
#define ADC_SELECT 6
#define PIN(bit) (1UL << (bit))

static uint16_t last_count;
static unsigned long elapsed_us;

static unsigned long micros(void *context)
{
    uint16_t count = (uint16_t)TIM14_COUNT;
    (void)context;
    elapsed_us += (uint16_t)(count - last_count);
    last_count = count;
    return elapsed_us;
}

static void output(int pin, int enabled)
{
    unsigned int offset = 2U * (unsigned int)pin;
    GPIO_MODE = (GPIO_MODE & ~(3UL << offset)) | ((unsigned long)enabled << offset);
}

static void drive_low(void *context, int pin, int low)
{
    (void)context;
    /* The output latch remains low. Input mode releases either bus line. */
    output(pin, low);
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (GPIO_INPUT & PIN(pin)) != 0;
}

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

static struct crisp_i2c_bus i2c;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

int crisp_stm32f030_circuit_init(void)
{
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, micros};
    static struct crisp_i2c_byte_bus bytes;
    REG(0x40021014UL) |= PIN(17); /* GPIOA */
    REG(0x4002101cUL) |= PIN(8);  /* TIM14 */
    GPIO_SET_RESET = PIN(MATRIX_SELECT) | PIN(ADC_SELECT) |
        PIN(SCL + 16) | PIN(SDA + 16) | PIN(SPI_CLOCK + 16) | PIN(SPI_MOSI + 16);
    output(SCL, 0);
    output(SDA, 0);
    output(SPI_MISO, 0);
    output(SPI_CLOCK, 1);
    output(SPI_MOSI, 1);
    output(MATRIX_SELECT, 1);
    output(ADC_SELECT, 1);
    TIM14 = 0;
    TIM14_PRESCALE = 7;
    TIM14_EVENT = 1;
    TIM14_COUNT = 0;
    last_count = 0;
    elapsed_us = 0;
    TIM14 = 1;
    spi.transfer = 0;
    lux_ready = 0;
    return crisp_i2c_gpio_bind(&gpio, &i2c, &bytes);
}

#include "../../core/spi-sensor-circuit.h"
