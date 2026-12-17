/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_devices.h>

#ifndef CRISP_BMP280_DECODER_ONLY
#ifdef CRISP_I2C_FIXED_EXCHANGE
extern int CRISP_I2C_FIXED_EXCHANGE(int, const unsigned char *, int, unsigned char *, int);
#define exchange_bytes(bus, address, output, writes, input, reads) \
    CRISP_I2C_FIXED_EXCHANGE(address, output, writes, input, reads)
#else
#define exchange_bytes(bus, address, output, writes, input, reads) \
    (bus)->exchange((bus)->context, address, output, writes, input, reads)
#endif

#if !defined(CRISP_I2C_BH1750_ONLY) && !defined(CRISP_I2C_OLED_PAGE_ONLY)
static int read_registers(const struct crisp_i2c_bus *bus, int address,
    unsigned char reg, unsigned char *data, int count)
{
    if (!bus || !bus->exchange)
        return -1;
    return exchange_bytes(bus, address, &reg, 1, data, count);
}

#endif

#if !defined(CRISP_I2C_AS5600_ONLY) && !defined(CRISP_I2C_BH1750_ONLY)
static int write_bytes(const struct crisp_i2c_bus *bus, int address,
    int first, int second, int count)
{
    unsigned char data[2];
    if (!bus || !bus->exchange)
        return -1;
    data[0] = (unsigned char)first;
    data[1] = (unsigned char)second;
    return exchange_bytes(bus, address, data, count, 0, 0);
}

#endif

#if !defined(CRISP_BMP280_ONLY) && !defined(CRISP_I2C_AS5600_ONLY) && !defined(CRISP_I2C_OLED_PAGE_ONLY)
int crisp_bh1750_start(const struct crisp_i2c_bus *bus, int address)
{
    static const unsigned char mode = 0x10;
    int status;
    if (!bus || !bus->delay_ms || !bus->exchange || (address != 0x23 && address != 0x5c))
        return -1;
    status = exchange_bytes(bus, address, &mode, 1, 0, 0);
    return status ? status : bus->delay_ms(bus->context, 180);
}

int crisp_bh1750_lux(const struct crisp_i2c_bus *bus, int address, unsigned *lux)
{
    unsigned char data[2];
    unsigned raw, quotient;
    int status;
    if (!bus || !bus->exchange || !lux || (address != 0x23 && address != 0x5c))
        return -1;
    status = exchange_bytes(bus, address, 0, 0, data, 2);
    if (!status) {
        raw = data[0] * 256U + data[1];
        quotient = raw / 6U;
        /* Divide before scaling so the conversion also fits a 16-bit int. */
        *lux = quotient * 5U + ((raw - quotient * 6U) * 5U + 3U) / 6U;
    }
    return status;
}

#endif

#if !defined(CRISP_BMP280_ONLY) && !defined(CRISP_I2C_BH1750_ONLY) && !defined(CRISP_I2C_OLED_PAGE_ONLY)
int crisp_as5600_read(const struct crisp_i2c_bus *bus, int selector)
{
    static const unsigned char regs[] = {0x0c, 0x0e, 0x0b, 0x1a, 0x1b};
    unsigned char data[2];
    int count, status;
    if (selector < 0 || selector >= (int)sizeof regs)
        return -1;
    count = selector == 2 || selector == 3 ? 1 : 2;
    status = read_registers(bus, 0x36, regs[selector], data, count);
    if (status)
        return status;
    return count == 1 ? data[0] : (data[0] & 15) * 256 + data[1];
}

#endif

#if !defined(CRISP_BMP280_ONLY) && !defined(CRISP_I2C_BH1750_ONLY) && !defined(CRISP_I2C_AS5600_ONLY)
#include "oled-init.h"
static int oled_command(const struct crisp_i2c_bus *bus, int address, int command)
{
    unsigned char data[2];
    if (!bus || !bus->exchange) return -1;
    data[0] = 0;
    data[1] = (unsigned char)command;
    return exchange_bytes(bus, address, data, 2, 0, 0);
}

int crisp_ssd1306_init(const struct crisp_i2c_bus *bus, int address)
{
    static const unsigned char sequence[] = CRISP_SSD1306_INIT_BYTES;
    unsigned i;
    int status = 0;
    if (address != 0x3c && address != 0x3d)
        return -1;
    for (i = 0; i < sizeof sequence && !status; ++i)
        status = oled_command(bus, address, sequence[i]);
    return status;
}

static int oled_seek(const struct crisp_i2c_bus *bus, int address, int page, int column)
{
    int status = oled_command(bus, address, 0xb0 + page);
    if (!status)
        status = oled_command(bus, address, column & 15);
    if (!status)
        status = oled_command(bus, address, 0x10 + column / 16);
    return status;
}

int crisp_ssd1306_page(const struct crisp_i2c_bus *bus, int address, int page,
    int column, const unsigned char *data, int count)
{
    int i, status;
    if ((address != 0x3c && address != 0x3d) || page < 0 || page > 7 ||
        column < 0 || column > 127 || !data || count <= 0 || count > 128 - column)
        return -1;
    status = oled_seek(bus, address, page, column);
    for (i = 0; i < count && !status; ++i)
        status = write_bytes(bus, address, 0x40, data[i], 2);
    return status;
}

#ifndef CRISP_I2C_OLED_PAGE_ONLY
int crisp_oled_write_pages(const struct crisp_i2c_bus *bus, int address, int start,
    const unsigned char *frame)
{
    int page, column, status = 0;
#ifdef CRISP_OLED_SHORT_TRANSPORT
    unsigned char data[3];
    /* The hosted Circuit bridge accepts a control byte and at most two
     * data bytes per transfer. The controller advances the column. */
    const int chunk = 2;
#else
    unsigned char data[129];
    const int chunk = 128;
#endif
    if (!bus || !bus->exchange || !frame || start < 0 || start > 4 ||
        (address != 0x3c && address != 0x3d))
        return -1;
    data[0] = 0x40;
    for (page = 0; page < 8 && !status; ++page) {
        status = oled_seek(bus, address, page, start);
        for (column = 0; column < 128 && !status; column += chunk) {
            int offset;
            for (offset = 0; offset < chunk; ++offset)
                data[offset + 1] = *frame++;
            status = bus->exchange(bus->context, address, data, chunk + 1, 0, 0);
        }
    }
    return status;
}

int crisp_ssd1306_write_frame(const struct crisp_i2c_bus *bus, int address,
    const unsigned char *frame)
{
    return crisp_oled_write_pages(bus, address, 0, frame);
}

int crisp_sh1106_init(const struct crisp_i2c_bus *bus, int address)
{
    /* SH1106 v2.6, power-on initialization for the internal DC-DC supply. */
    static const unsigned char sequence[] = CRISP_SH1106_INIT_BYTES;
    unsigned i;
    int status = 0;
    if (address != 0x3c && address != 0x3d)
        return -1;
    for (i = 0; i < sizeof sequence && !status; ++i)
        status = oled_command(bus, address, sequence[i]);
    return status;
}

#endif
#endif

#endif /* CRISP_BMP280_DECODER_ONLY */

#if !defined(CRISP_I2C_DISPLAY_SENSORS_ONLY) && !defined(CRISP_I2C_BH1750_ONLY) && \
    !defined(CRISP_I2C_AS5600_ONLY) && !defined(CRISP_I2C_OLED_PAGE_ONLY)
#ifndef CRISP_BMP280_DECODER_ONLY
int crisp_bmp280_start(const struct crisp_i2c_bus *bus, int address)
{
    unsigned char id;
    int status;
    if (!bus || !bus->delay_ms || (address != 0x76 && address != 0x77))
        return -1;
    status = read_registers(bus, address, 0xd0, &id, 1);
    if (status || id != 0x58)
        return status ? status : -1;
    status = write_bytes(bus, address, 0xf4, 0x27, 2);
    return status ? status : bus->delay_ms(bus->context, 10);
}

#endif

#ifndef CRISP_BMP280_EXTERNAL_COMPENSATION
#if defined(CRISP_BMP280_FIXED32) || (defined(__ACK) && defined(__rp2040))

/* Bosch BMP280 rev. 1.26 section 8.2. Keep the 32-bit intermediates
 * representable even when a bus returns damaged calibration data. */
static long trim(const unsigned char *bytes, unsigned char index, unsigned char sign)
{
    unsigned short value = bytes[index * 2] | ((unsigned short)bytes[index * 2 + 1] << 8);
    if (sign && value >= 32768U)
        return (long)(value & 32767U) - 32768L;
    return value;
}

static long floor_shift(long value, unsigned char bits)
{
    if (value >= 0)
        return value >> bits;
    return -1L - ((-1L - value) >> bits);
}

#if defined(CRISP_BMP280_DECODER_ONLY) && defined(__SDCC_mcs51)
static __data long bmp_product;
static int multiply_checked(long a, long b)
#define PRODUCT bmp_product
#else
static int multiply32(long a, long b, long *result)
#define PRODUCT (*result)
#endif
{
    unsigned long left = a < 0 ? 0UL - (unsigned long)a : (unsigned long)a;
    unsigned long right = b < 0 ? 0UL - (unsigned long)b : (unsigned long)b;
    int negative = (a < 0) != (b < 0);
    unsigned long limit = negative ? 2147483648UL : 2147483647UL;
    unsigned long magnitude;
    if (right && left > (limit / right))
        return -1;
    magnitude = left * right;
    if (negative && magnitude == 2147483648UL)
        PRODUCT = -2147483647L - 1;
    else
        PRODUCT = negative ? -(long)magnitude : (long)magnitude;
    return 0;
}

#undef PRODUCT
#if defined(CRISP_BMP280_DECODER_ONLY) && defined(__SDCC_mcs51)
#define multiply32(a, b, result) (multiply_checked((a), (b)) ? -1 : (*(result) = bmp_product, 0))
#endif

static int add32(long a, long b, long *result)
{
    if ((b >= 0 && a > 2147483647L - b) || (b < 0 && a < (-2147483647L - 1) - b))
        return -1;
    *result = a + b;
    return 0;
}

static int compensate(const unsigned char *cal, long adc_t, long adc_p,
    struct crisp_bmp280_sample *sample)
{
#ifdef CRISP_BMP280_DECODER_ONLY
    /* The dedicated bare-metal reader serializes calls. Static scratch
     * reduces stack pressure on 16-bit compilers with small stacks. */
#ifdef __SDCC_mcs51
    static __data long delta, linear, quadratic, fine, temp, offset, scale, correction, x, square;
    static __data unsigned long denominator, pressure;
#else
    static long delta, linear, quadratic, fine, temp, offset, scale, correction, x, square;
    static unsigned long denominator, pressure;
#endif
#else
    long delta, linear, quadratic, fine, temp, offset, scale, correction, x, square;
    unsigned long denominator, pressure;
#endif
    delta = (adc_t >> 4) - trim(cal, 0, 0);
    if (multiply32((adc_t >> 3) - trim(cal, 0, 0) * 2, trim(cal, 1, 1), &linear) ||
        multiply32(delta, delta, &quadratic) ||
        multiply32(quadratic >> 12, trim(cal, 2, 1), &quadratic))
        return -1;
    fine = floor_shift(linear, 11) + floor_shift(quadratic, 14);
    temp = floor_shift(fine * 5 + 128, 8);
    if (temp < -4000L || temp > 8500L)
        return -1;

    x = floor_shift(fine, 1) - 64000L;
    delta = floor_shift(x, 2);
    if (multiply32(delta, delta, &square) ||
        multiply32(square >> 11, trim(cal, 8, 1), &offset) ||
        multiply32(x, trim(cal, 7, 1) * 2, &linear) ||
        add32(offset, linear, &offset) ||
        add32(floor_shift(offset, 2), trim(cal, 6, 1) * 65536L, &offset) ||
        multiply32(square >> 13, trim(cal, 5, 1), &quadratic) ||
        multiply32(x, trim(cal, 4, 1), &linear))
        return -1;

    /* The shifted 32-bit intermediates sum within the signed range. */
    scale = floor_shift(quadratic, 3) + floor_shift(linear, 1);
    scale = 32768L + floor_shift(scale, 18);
    denominator = ((unsigned long)scale * (unsigned long)trim(cal, 3, 0)) >> 15;
    delta = 1048576L - adc_p - floor_shift(offset, 12);
    if (!denominator || delta <= 0 || (unsigned long)delta > 0xffffffffUL / 3125UL)
        return -1;
    pressure = (unsigned long)delta * 3125UL;
    if (pressure < 2147483648UL) {
        pressure = (pressure * 2 / denominator);
    } else {
        pressure /= denominator;
        if (pressure > 100000UL)
            return -1;
        pressure *= 2;
    }
    if (pressure > 200000UL)
        return -1;
    delta = (long)(pressure >> 3);
    if (multiply32((delta * delta) >> 13, trim(cal, 11, 1), &quadratic) ||
        multiply32((long)(pressure >> 2), trim(cal, 10, 1), &linear))
        return -1;
    correction = floor_shift(quadratic, 12) + floor_shift(linear, 13) + trim(cal, 9, 1);
    delta = (long)pressure + floor_shift(correction, 4);
    if (delta < 30000L || delta > 110000L)
        return -1;
    sample->centidegrees = (int)temp;
    sample->decapascals = (unsigned)((delta + 5) / 10);
    return 0;
}

#else

static double trim(const unsigned char *bytes, int index, int sign)
{
    unsigned value = bytes[index * 2] | ((unsigned)bytes[index * 2 + 1] << 8);
    return sign && value >= 32768U ? (double)value - 65536.0 : (double)value;
}

static int compensate(const unsigned char *cal, long adc_t, long adc_p,
    struct crisp_bmp280_sample *sample)
{
    double v1, v2, fine, t, p;
    v1 = (adc_t / 16384.0 - trim(cal, 0, 0) / 1024.0) * trim(cal, 1, 1);
    v2 = adc_t / 131072.0 - trim(cal, 0, 0) / 8192.0;
    fine = v1 + v2 * v2 * trim(cal, 2, 1);
    t = fine / 51.2;
    v1 = fine / 2.0 - 64000.0;
    v2 = v1 * v1 * trim(cal, 8, 1) / 32768.0 + v1 * trim(cal, 7, 1) * 2.0;
    v2 = v2 / 4.0 + trim(cal, 6, 1) * 65536.0;
    v1 = (trim(cal, 5, 1) * v1 * v1 / 524288.0 + trim(cal, 4, 1) * v1) / 524288.0;
    v1 = (1.0 + v1 / 32768.0) * trim(cal, 3, 0);
    if (v1 == 0.0)
        return -1;
    p = (1048576.0 - adc_p - v2 / 4096.0) * 6250.0 / v1;
    p += (trim(cal, 11, 1) * p * p / 2147483648.0 +
        p * trim(cal, 10, 1) / 32768.0 + trim(cal, 9, 1)) / 16.0;
    if (t < -4000.5 || t > 8500.5 || p < 30000.0 || p > 110000.0)
        return -1;
    sample->centidegrees = (int)(t + (t < 0 ? -0.5 : 0.5));
    sample->decapascals = (unsigned)(p / 10.0 + 0.5);
    return 0;
}

#endif

static long raw20(const unsigned char *bytes)
{
    return ((long)(bytes[0] * 256U + bytes[1]) << 4) + (bytes[2] >> 4);
}

#ifdef CRISP_BMP280_COMPENSATION_EXPORT
int crisp_bmp280_decode(const unsigned char *cal, const unsigned char *bytes,
    struct crisp_bmp280_sample *sample)
#else
static int crisp_bmp280_decode(const unsigned char *cal, const unsigned char *bytes,
    struct crisp_bmp280_sample *sample)
#endif
{
    long adc_p = raw20(bytes), adc_t = raw20(bytes + 3);
    if (adc_p == 0x80000L || adc_t == 0x80000L)
        return -1;
    return compensate(cal, adc_t, adc_p, sample);
}
#else
extern int crisp_bmp280_decode(const unsigned char *cal, const unsigned char *bytes,
    struct crisp_bmp280_sample *sample);
#endif

#ifndef CRISP_BMP280_DECODER_ONLY
int crisp_bmp280_read(const struct crisp_i2c_bus *bus, int address, struct crisp_bmp280_sample *sample)
{
    unsigned char cal[24], bytes[6];
    int offset, status;
    if (!sample || (address != 0x76 && address != 0x77))
        return -1;
    for (offset = 0; offset < 24; offset += 8) {
        status = read_registers(bus, address, (unsigned char)(0x88 + offset), cal + offset, 8);
        if (status)
            return status;
    }
    status = read_registers(bus, address, 0xf7, bytes, 6);
    if (status)
        return status;
    return crisp_bmp280_decode(cal, bytes, sample);
}

int crisp_servo_duty(int pulse_ms)
{
    return pulse_ms == 1 || pulse_ms == 2 ? pulse_ms * 5 : -1;
}
#endif
#endif
