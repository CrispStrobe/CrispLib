/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"
#include <crisp/spi_peripherals.h>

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

struct pin {
    uint32_t port;
    unsigned number;
};

static const struct pin clock = {GPIO0, 17};
static const struct pin mosi = {GPIO0, 13};
static const struct pin miso = {GPIO0, 1};
static const struct pin matrix = {GPIO0, 12};
static const struct pin adc = {GPIO1, 2};

static void write_pin(const struct pin *pin, int high)
{
    REG(pin->port + (high ? OUT_SET : OUT_CLEAR)) = 1u << pin->number;
}

static void init_pin(const struct pin *pin, int output, int high)
{
    REG(pin->port + PIN_CONFIG + 4u * pin->number) = 0;
    write_pin(pin, high);
    REG(pin->port + (output ? DIR_SET : DIR_CLEAR)) = 1u << pin->number;
}

static void spi_pause(void)
{
    const unsigned long start = micros(0);
    while (micros(0) - start < 3u) {}
}

static int transfer(void *context, const unsigned char *output, unsigned char *input, int count)
{
    const struct pin *select = context;
    int i;
    if (!output || count <= 0 || count > 255 || (input && select != &adc))
        return -1;

    write_pin(select, 0);
    for (i = 0; i < count; ++i) {
        unsigned mask, received = 0;
        for (mask = 128; mask != 0; mask >>= 1) {
            write_pin(&mosi, output[i] & mask);
            spi_pause();
            write_pin(&clock, 1);
            spi_pause();
            if (input)
                received = (received << 1) | ((GPIO_IN >> miso.number) & 1u);
            write_pin(&clock, 0);
        }
        if (input)
            input[i] = (unsigned char)received;
    }
    spi_pause();
    write_pin(select, 1);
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

static struct crisp_i2c_bus i2c;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

int crisp_microbit_i2c_init(void)
{
    static struct crisp_i2c_byte_bus bytes;
    init_pin(&matrix, 1, 1);
    init_pin(&adc, 1, 1);
    init_pin(&clock, 1, 0);
    init_pin(&mosi, 1, 0);
    init_pin(&miso, 0, 0);
    spi.transfer = 0;
    lux_ready = 0;
    return bind_i2c(&i2c, &bytes);
}

#include "../../core/spi-sensor-circuit.h"
