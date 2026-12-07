/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>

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

static unsigned long micros(void *context)
{
    unsigned count = crisp_w65c22_t2_word();
    (void)context;
    elapsed += (previous_count - count) & 65535U;
    previous_count = count;
    return elapsed;
}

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
    static struct crisp_i2c_gpio gpio = {0, 14, 15, drive_low, read_pin, micros};
    int status;
    if (!bus || !bytes)
        return CRISP_I2C_GPIO_INVALID;
    DIRECTION_B = 0;
    PORT_B = 0;
    /* Live inputs, PHI2-driven Timer 2, and GPIO ownership of PB7. */
    AUXILIARY &= 0x5d;
    INTERRUPT_ENABLE = 0x20;
    T2_LOW = 255;
    T2_HIGH = 255;
    previous_count = 65535U;
    elapsed = 0;
    status = crisp_i2c_gpio_bind(&gpio, bus, bytes);
    if (!status)
        bus->delay_ms = delay_ms;
    return status;
}
