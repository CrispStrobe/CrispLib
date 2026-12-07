/* SPDX-License-Identifier: MIT */
#include <crisp/i2c_gpio.h>
#include <crisp/spi_peripherals.h>

#define SCL 14
#define SDA 15
#define SPI_CLOCK 8
#define SPI_MOSI 9
#define SELECTS_IDLE 12
#define SPI_MAX_BYTES 255

extern void crisp_latch_write(int levels);
extern unsigned crisp_latch_read(void);
extern void crisp_z80_tick_ms(void);
extern void crisp_z80_spi_frame(void);

static unsigned latch;
static unsigned long poll_time;
unsigned char crisp_z80_spi_buffer[SPI_MAX_BYTES];
unsigned char crisp_z80_spi_select, crisp_z80_spi_count;

static void drive_low(void *context, int pin, int low)
{
    unsigned mask = pin == SCL ? 32U : 16U;
    (void)context;
    latch = low ? latch | mask : latch & ~mask;
    crisp_latch_write(latch);
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (crisp_latch_read() & (pin == SCL ? 2 : 1)) != 0;
}

/* This counter is local to the bounded bus poll on the fixed 7.3728 MHz
 * route. Device delays use the separate millisecond loop. */
static unsigned long poll_micros(void *context)
{
    (void)context;
    return poll_time += 8;
}

static int wait_ms(void *context, int duration)
{
    (void)context;
    if (duration < 0 || duration > 32767)
        return -1;
    while (duration-- > 0) crisp_z80_tick_ms();
    return 0;
}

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

static struct crisp_i2c_bus i2c;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;

#define clcircuit circuit_service
#include "../../core/spi-sensor-circuit.h"
#undef clcircuit

static int initialize(void)
{
    static struct crisp_i2c_gpio gpio = {0, SCL, SDA, drive_low, read_pin, poll_micros};
    static struct crisp_i2c_byte_bus bytes;
    int status;
    latch = SELECTS_IDLE;
    crisp_latch_write(latch);
    status = crisp_i2c_gpio_bind(&gpio, &i2c, &bytes);
    if (!status) i2c.delay_ms = wait_ms;
    return status;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!i2c.exchange && initialize()) return -1;
    return circuit_service(service, a, b, c, d);
}

void clbcircuit(int *result, const int *d, const int *c, const int *b,
    const int *a, const int *service)
{
    *result = clcircuit(*service, *a, *b, *c, *d);
}
