/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>

#ifdef CRISP_VIA_SPI
#include "spi-pins.h"
#endif

#ifndef CRISP_VIA_BASE
#define CRISP_VIA_BASE 0x6000U
#endif
#define VIA(register) (*(volatile unsigned char *)(CRISP_VIA_BASE + (register)))
#define PORT_B VIA(0)
#define DIRECTION_B VIA(2)
#define T2_LOW VIA(8)
#define T2_HIGH VIA(9)
#define AUXILIARY VIA(11)
#define INTERRUPT_ENABLE VIA(14)

#ifndef CRISP_VIA_FAST_I2C
#define SCL_MASK 0x40
#define SDA_MASK 0x80

static unsigned previous_count;
static unsigned long elapsed;

static void drive_low(void *context, int pin, int low)
{
    unsigned char mask = pin == 14 ? SCL_MASK : SDA_MASK;
    (void)context;
    if (low)
        DIRECTION_B |= mask;
    else
        DIRECTION_B &= (unsigned char)~mask;
}

static int read_pin(void *context, int pin)
{
    (void)context;
    return (PORT_B & (pin == 14 ? SCL_MASK : SDA_MASK)) != 0;
}

#endif

#ifdef CRISP_VIA_ACK_T2
extern unsigned crisp_w65c22_t2_word(void);
#else
static unsigned crisp_w65c22_t2_word(void)
{
    unsigned char high, low;
    do {
        high = T2_HIGH;
        low = T2_LOW;
    } while (high != T2_HIGH);
    return (unsigned)high * 256U + low;
}
#endif

#ifndef CRISP_VIA_FAST_I2C
static unsigned long micros(void *context)
{
    unsigned count = crisp_w65c22_t2_word();
    (void)context;
    elapsed += (previous_count - count) & 65535U;
    previous_count = count;
    return elapsed;
}

#else
/* The assembly owns the whole bus exchange. Copying outside the
 * frame keeps per-byte C calling overhead off the wire. */
#define MAX_BYTES 129
unsigned char crisp_via_i2c_address, crisp_via_i2c_tx_count, crisp_via_i2c_rx_count;
unsigned char crisp_via_i2c_buffer[MAX_BYTES], crisp_via_i2c_shift;
unsigned char crisp_via_i2c_status, crisp_via_i2c_saved_x;
extern void crisp_via_i2c_transfer(void);

static int exchange(void *context, int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    int i;
    (void)context;
    if (address < 8 || address > 119 || write_count < 0 || write_count > MAX_BYTES ||
        read_count < 0 || read_count > MAX_BYTES || (!write_count && !read_count) ||
        (write_count && !output) || (read_count && !input))
        return CRISP_I2C_GPIO_INVALID;

    crisp_via_i2c_address = (unsigned char)(address * 2);
    crisp_via_i2c_tx_count = (unsigned char)write_count;
    crisp_via_i2c_rx_count = (unsigned char)read_count;
    for (i = 0; i < write_count; ++i)
        crisp_via_i2c_buffer[i] = output[i];
    crisp_via_i2c_transfer();
    if (crisp_via_i2c_status)
        return -(int)crisp_via_i2c_status;
    for (i = 0; i < read_count; ++i)
        input[i] = crisp_via_i2c_buffer[i];
    return 0;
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
#endif

/* Each chunk fits in the VIA counter's modulo-65536 interval. The
 * 16-bit arithmetic also keeps this path independent of the ACK 6502
 * runtime's long-integer multiplication and comparison. */
static int delay_ms(void *context, int milliseconds)
{
    (void)context;
    if (milliseconds < 0 || milliseconds > 32767)
        return CRISP_I2C_GPIO_INVALID;
    while (milliseconds) {
        int chunk_ms = milliseconds > 16 ? 16 : milliseconds;
        unsigned limit = (unsigned)chunk_ms * 1000U;
        unsigned start = crisp_w65c22_t2_word();
        while (((start - crisp_w65c22_t2_word()) & 65535U) < limit) {}
        milliseconds -= chunk_ms;
    }
    return 0;
}

int crisp_w65c22_i2c_bind(struct crisp_i2c_bus *bus, struct crisp_i2c_byte_bus *bytes)
{
#ifndef CRISP_VIA_FAST_I2C
    static struct crisp_i2c_gpio gpio = {0, 14, 15, drive_low, read_pin, micros};
    int status;
#endif
    if (!bus || !bytes)
        return CRISP_I2C_GPIO_INVALID;
    DIRECTION_B = 0;
#ifdef CRISP_VIA_SPI
    PORT_B = CRISP_VIA_SPI_IDLE;
    DIRECTION_B = CRISP_VIA_SPI_OUTPUTS;
#else
    PORT_B = 0;
#endif
    /* Live inputs, PHI2-driven Timer 2, and GPIO ownership of PB7. */
    AUXILIARY &= 0x5d;
    INTERRUPT_ENABLE = 0x20;
    T2_LOW = 255;
    T2_HIGH = 255;
#ifdef CRISP_VIA_FAST_I2C
    bus->context = 0;
    bus->exchange = exchange;
    bus->delay_ms = delay_ms;
    bytes->context = 0;
    bytes->write_byte = byte_write;
    bytes->read_byte = byte_read;
    return 0;
#else
    previous_count = 65535U;
    elapsed = 0;
    status = crisp_i2c_gpio_bind(&gpio, bus, bytes);
    if (!status)
        bus->delay_ms = delay_ms;
    return status;
#endif
}
