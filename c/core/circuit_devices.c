/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_devices.h>

static int read_registers(const struct crisp_i2c_bus *bus, int address,
    unsigned char reg, unsigned char *data, int count)
{
    if (!bus || !bus->exchange)
        return -1;
    return bus->exchange(bus->context, address, &reg, 1, data, count);
}

static int write_bytes(const struct crisp_i2c_bus *bus, int address,
    int first, int second, int count)
{
    unsigned char data[2];
    if (!bus || !bus->exchange)
        return -1;
    data[0] = (unsigned char)first;
    data[1] = (unsigned char)second;
    return bus->exchange(bus->context, address, data, count, 0, 0);
}

int crisp_bh1750_start(const struct crisp_i2c_bus *bus, int address)
{
    int status;
    if (!bus || !bus->delay_ms || (address != 0x23 && address != 0x5c))
        return -1;
    status = write_bytes(bus, address, 0x10, 0, 1);
    return status ? status : bus->delay_ms(bus->context, 180);
}

int crisp_bh1750_lux(const struct crisp_i2c_bus *bus, int address, unsigned *lux)
{
    unsigned char data[2];
    int status;
    if (!bus || !bus->exchange || !lux || (address != 0x23 && address != 0x5c))
        return -1;
    status = bus->exchange(bus->context, address, 0, 0, data, 2);
    if (!status)
        *lux = (unsigned)(((data[0] * 256UL + data[1]) * 5 + 3) / 6);
    return status;
}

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

static int oled_command(const struct crisp_i2c_bus *bus, int address, int command)
{
    return write_bytes(bus, address, 0, command, 2);
}

int crisp_ssd1306_init(const struct crisp_i2c_bus *bus, int address)
{
    static const unsigned char sequence[] = {
        0xae, 0xd5, 0x80, 0xa8, 63, 0xd3, 0, 0x40, 0x8d, 0x14,
        0x20, 2, 0xa0, 0xc0, 0xda, 0x12, 0x81, 0x7f, 0xd9, 0xf1,
        0xdb, 0x40, 0xa4, 0xa6, 0xaf
    };
    unsigned i;
    int status = 0;
    if (address != 0x3c && address != 0x3d)
        return -1;
    for (i = 0; i < sizeof sequence && !status; ++i)
        status = oled_command(bus, address, sequence[i]);
    return status;
}

int crisp_ssd1306_page(const struct crisp_i2c_bus *bus, int address, int page,
    int column, const unsigned char *data, int count)
{
    int i, status;
    if ((address != 0x3c && address != 0x3d) || page < 0 || page > 7 ||
        column < 0 || column > 127 || !data || count <= 0 || count > 128 - column)
        return -1;
    status = oled_command(bus, address, 0xb0 + page);
    if (!status)
        status = oled_command(bus, address, column & 15);
    if (!status)
        status = oled_command(bus, address, 0x10 + column / 16);
    for (i = 0; i < count && !status; ++i)
        status = write_bytes(bus, address, 0x40, data[i], 2);
    return status;
}

static double trim(const unsigned char *bytes, int index, int sign)
{
    unsigned value = bytes[index * 2] | ((unsigned)bytes[index * 2 + 1] << 8);
    return sign && value >= 32768U ? (double)value - 65536.0 : (double)value;
}

static long raw20(const unsigned char *bytes)
{
    return bytes[0] * 4096L + bytes[1] * 16L + bytes[2] / 16;
}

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

int crisp_bmp280_read(const struct crisp_i2c_bus *bus, int address, struct crisp_bmp280_sample *sample)
{
    unsigned char cal[24], bytes[6];
    double v1, v2, fine, t, p;
    long adc_p, adc_t;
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
    adc_p = raw20(bytes);
    adc_t = raw20(bytes + 3);
    if (adc_p == 0x80000L || adc_t == 0x80000L)
        return -1;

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

int crisp_servo_duty(int pulse_ms)
{
    return pulse_ms == 1 || pulse_ms == 2 ? pulse_ms * 5 : -1;
}
