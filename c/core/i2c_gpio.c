/* SPDX-License-Identifier: MIT */
#include <crisp/i2c_gpio.h>

#define HALF_PERIOD_US 6UL
#define TIMEOUT_US 1000UL
#define MAX_BYTES 129

/* A 1 MHz W65C22 provider can supply the minimum edge spacing in the
 * register-access instructions. Millisecond device delays still use the timer. */
#ifdef CRISP_I2C_GPIO_CPU_PACES_PINS
#define EDGE_PAUSE(bus) ((void)(bus))
#else
#define EDGE_PAUSE(bus) wait_us(bus, HALF_PERIOD_US)
#endif

static void wait_us(const struct crisp_i2c_gpio *bus, unsigned long interval)
{
    unsigned long start = bus->micros(bus->context);
    while (bus->micros(bus->context) - start < interval) {}
}

static int wait_high(const struct crisp_i2c_gpio *bus, int pin)
{
    unsigned long start;
#ifdef CRISP_I2C_GPIO_CPU_PACES_PINS
    if (bus->read(bus->context, pin))
        return 0;
#endif
    start = bus->micros(bus->context);
    while (!bus->read(bus->context, pin)) {
        if (bus->micros(bus->context) - start >= TIMEOUT_US)
            return CRISP_I2C_GPIO_TIMEOUT;
    }
    return 0;
}

static int start(const struct crisp_i2c_gpio *bus)
{
    bus->drive_low(bus->context, bus->sda, 0);
    EDGE_PAUSE(bus);
    bus->drive_low(bus->context, bus->scl, 0);
    if (wait_high(bus, bus->scl) || wait_high(bus, bus->sda))
        return CRISP_I2C_GPIO_TIMEOUT;
    EDGE_PAUSE(bus);
    bus->drive_low(bus->context, bus->sda, 1);
    EDGE_PAUSE(bus);
    bus->drive_low(bus->context, bus->scl, 1);
    return 0;
}

static int stop(const struct crisp_i2c_gpio *bus)
{
    bus->drive_low(bus->context, bus->sda, 1);
    EDGE_PAUSE(bus);
    bus->drive_low(bus->context, bus->scl, 0);
    if (wait_high(bus, bus->scl))
        return CRISP_I2C_GPIO_TIMEOUT;
    EDGE_PAUSE(bus);
    bus->drive_low(bus->context, bus->sda, 0);
    return wait_high(bus, bus->sda);
}

static int clock_bit(const struct crisp_i2c_gpio *bus, int release)
{
    int bit;
    bus->drive_low(bus->context, bus->sda, !release);
    EDGE_PAUSE(bus);
    bus->drive_low(bus->context, bus->scl, 0);
    if (wait_high(bus, bus->scl))
        return CRISP_I2C_GPIO_TIMEOUT;
    EDGE_PAUSE(bus);
    bit = bus->read(bus->context, bus->sda);
    bus->drive_low(bus->context, bus->scl, 1);
    return bit;
}

static int write_byte(const struct crisp_i2c_gpio *bus, int value)
{
    int mask, bit;
    for (mask = 128; mask; mask >>= 1) {
        bit = clock_bit(bus, value & mask);
        if (bit < 0)
            return bit;
    }
    bit = clock_bit(bus, 1);
    return bit > 0 ? CRISP_I2C_GPIO_NACK : bit;
}

static int read_byte(const struct crisp_i2c_gpio *bus, unsigned char *value, int last)
{
    int i, byte = 0, bit;
    for (i = 0; i < 8; ++i) {
        bit = clock_bit(bus, 1);
        if (bit < 0)
            return bit;
        byte = byte * 2 + bit;
    }
    bit = clock_bit(bus, last);
    if (bit < 0)
        return bit;
    *value = (unsigned char)byte;
    return 0;
}

static int exchange(void *context, int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    const struct crisp_i2c_gpio *bus = context;
    int i, status;
    if (address < 8 || address > 119 || write_count < 0 || write_count > MAX_BYTES ||
        read_count < 0 || read_count > MAX_BYTES || (!write_count && !read_count) ||
        (write_count && !output) || (read_count && !input))
        return CRISP_I2C_GPIO_INVALID;

    status = start(bus);
    if (!status && write_count) {
        status = write_byte(bus, address * 2);
        for (i = 0; !status && i < write_count; ++i)
            status = write_byte(bus, output[i]);
        if (!status && read_count)
            status = start(bus);
    }
    if (!status && read_count) {
        status = write_byte(bus, address * 2 + 1);
        for (i = 0; !status && i < read_count; ++i)
            status = read_byte(bus, &input[i], i == read_count - 1);
    }
    if (status != CRISP_I2C_GPIO_TIMEOUT && stop(bus))
        status = CRISP_I2C_GPIO_TIMEOUT;
    if (status == CRISP_I2C_GPIO_TIMEOUT) {
        bus->drive_low(bus->context, bus->sda, 0);
        bus->drive_low(bus->context, bus->scl, 0);
    }
    return status;
}

static int byte_write(void *context, int address, int value)
{
    unsigned char octet = (unsigned char)value;
    if (value < 0 || value > 255)
        return CRISP_I2C_GPIO_INVALID;
    return exchange(context, address, &octet, 1, 0, 0);
}

static int byte_read(void *context, int address)
{
    unsigned char octet;
    int status = exchange(context, address, 0, 0, &octet, 1);
    return status ? status : octet;
}

static int delay_ms(void *context, int milliseconds)
{
    if (milliseconds < 0 || milliseconds > 32767)
        return CRISP_I2C_GPIO_INVALID;
    wait_us(context, (unsigned long)milliseconds * 1000UL);
    return 0;
}

int crisp_i2c_gpio_bind(struct crisp_i2c_gpio *gpio, struct crisp_i2c_bus *bus,
    struct crisp_i2c_byte_bus *byte_bus)
{
    if (!gpio || !bus || !byte_bus || !gpio->drive_low || !gpio->read || !gpio->micros ||
        gpio->scl < 0 || gpio->sda < 0 || gpio->scl == gpio->sda)
        return CRISP_I2C_GPIO_INVALID;
    bus->context = gpio;
    bus->exchange = exchange;
    bus->delay_ms = delay_ms;
    byte_bus->context = gpio;
    byte_bus->write_byte = byte_write;
    byte_bus->read_byte = byte_read;
    gpio->drive_low(gpio->context, gpio->sda, 0);
    gpio->drive_low(gpio->context, gpio->scl, 0);
    return 0;
}
