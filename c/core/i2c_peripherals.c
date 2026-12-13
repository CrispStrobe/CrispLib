/* SPDX-License-Identifier: MIT */
#include <crisp/i2c_peripherals.h>

#define DS3231_ADDRESS 0x68
#define DS3231_STATUS 0x0f
#define DS3231_TEMPERATURE 0x11

#ifdef CRISP_STC89_I2C
/* The STC89 has one fixed bus. Direct calls avoid indirect-call stack
 * frames when the EM BASIC runtime is already using on-chip XRAM. */
int crisp_stc89_i2c_exchange(int, const unsigned char *, int, unsigned char *, int);
int crisp_stc89_i2c_wait(int);
#define TRANSFER(bus, addr, out, wn, in, rn) crisp_stc89_i2c_exchange(addr, out, wn, in, rn)
#define WAIT(bus, ms) crisp_stc89_i2c_wait(ms)
#define TRANSFER_READY(bus) ((bus) != 0)
#define WAIT_READY(bus) ((bus) != 0)
#else
#define TRANSFER(bus, addr, out, wn, in, rn) (bus)->exchange((bus)->context, addr, out, wn, in, rn)
#define WAIT(bus, ms) (bus)->delay_ms((bus)->context, ms)
#define TRANSFER_READY(bus) ((bus) && (bus)->exchange)
#define WAIT_READY(bus) ((bus) && (bus)->delay_ms)
#endif

static int read_registers(const struct crisp_i2c_bus *bus, int address,
    int reg, unsigned char *values, int count)
{
    unsigned char pointer = (unsigned char)reg;
    if (!TRANSFER_READY(bus))
        return -1;
    return TRANSFER(bus, address, &pointer, 1, values, count);
}

static int write_pair(const struct crisp_i2c_bus *bus, int address, int first, int second)
{
    unsigned char bytes[2];
    if (!TRANSFER_READY(bus))
        return -1;
    bytes[0] = (unsigned char)first;
    bytes[1] = (unsigned char)second;
    return TRANSFER(bus, address, bytes, 2, 0, 0);
}

#if !defined(CRISP_I2C_DAC_ONLY)
static int from_bcd(int packed)
{
    if (packed % 16 > 9 || packed / 16 > 9)
        return -1;
    return packed / 16 * 10 + packed % 16;
}

static int field_valid(int field, int value)
{
    static const unsigned char minimum[] = {0, 0, 0, 1, 1, 1, 0};
    static const unsigned char maximum[] = {59, 59, 23, 7, 31, 12, 99};
    return field >= 0 && field < CRISP_RTC_FIELDS &&
        value >= minimum[field] && value <= maximum[field];
}

int crisp_ds3231_decode(unsigned char raw[CRISP_RTC_FIELDS])
{
    static const unsigned char mask[] = {0x7f, 0x7f, 0x3f, 0x07, 0x3f, 0x1f, 0xff};
    int i, hour, value;
    if (!raw || (raw[CRISP_RTC_MONTH] & 0x80))
        return -1;
    for (i = 0; i < CRISP_RTC_FIELDS; ++i) {
        if (i == CRISP_RTC_HOURS && (raw[i] & 0x40)) {
            hour = from_bcd(raw[i] & 0x1f);
            if (hour < 1 || hour > 12)
                return -1;
            value = hour % 12 + ((raw[i] & 0x20) ? 12 : 0);
        } else {
            value = from_bcd(raw[i] & mask[i]);
        }
        if (!field_valid(i, value))
            return -1;
        raw[i] = (unsigned char)value;
    }
    return 0;
}

int crisp_ds3231_snapshot(const struct crisp_i2c_bus *bus, unsigned char fields[CRISP_RTC_FIELDS])
{
    unsigned char raw[CRISP_RTC_FIELDS];
    int i, status;
    if (!fields)
        return -1;
    status = read_registers(bus, DS3231_ADDRESS, 0, raw, CRISP_RTC_FIELDS);
    if (!status)
        status = crisp_ds3231_decode(raw);
    if (status)
        return status;
    for (i = 0; i < CRISP_RTC_FIELDS; ++i)
        fields[i] = raw[i];
    return 0;
}

int crisp_ds3231_set_field(const struct crisp_i2c_bus *bus, int field, int value)
{
    if (!field_valid(field, value))
        return -1;
    return write_pair(bus, DS3231_ADDRESS, field, value / 10 * 16 + value % 10);
}

int crisp_ds3231_oscillator_stopped(const struct crisp_i2c_bus *bus)
{
    unsigned char value;
    int status = read_registers(bus, DS3231_ADDRESS, DS3231_STATUS, &value, 1);
    return status ? status : (value & 0x80) != 0;
}

int crisp_ds3231_clear_oscillator_flag(const struct crisp_i2c_bus *bus)
{
    unsigned char value;
    int status = read_registers(bus, DS3231_ADDRESS, DS3231_STATUS, &value, 1);
    /* Alarm bits are write-zero-to-clear. Write ones even if a flag was
     * clear on read so a fresh event during this operation is retained. */
    return status ? status : write_pair(bus, DS3231_ADDRESS, DS3231_STATUS, (value & 0x7f) | 3);
}

int crisp_ds3231_temperature(const struct crisp_i2c_bus *bus, int *quarters)
{
    unsigned char bytes[2];
    int status, whole;
    if (!quarters)
        return -1;
    status = read_registers(bus, DS3231_ADDRESS, DS3231_TEMPERATURE, bytes, 2);
    if (status)
        return status;
    whole = bytes[0] < 128 ? bytes[0] : (int)bytes[0] - 256;
    *quarters = 4 * whole + bytes[1] / 64;
    return 0;
}
#endif

#if !defined(CRISP_I2C_RTC_ONLY)
int crisp_mcp4725_write(const struct crisp_i2c_bus *bus, int address, int code)
{
    if (address < 0x60 || address > 0x67 || code < 0 || code > 4095)
        return -1;
    return write_pair(bus, address, code / 256, code % 256);
}

int crisp_mcp4725_read(const struct crisp_i2c_bus *bus, int address)
{
    unsigned char bytes[3];
    int status;
    if (!TRANSFER_READY(bus) || address < 0x60 || address > 0x67)
        return -1;
    status = TRANSFER(bus, address, 0, 0, bytes, 3);
    return status ? status : bytes[1] * 16 + bytes[2] / 16;
}
#endif

#if !defined(CRISP_I2C_RTC_ONLY) && !defined(CRISP_I2C_DAC_ONLY)
int crisp_at24c02_write(const struct crisp_i2c_bus *bus, int address, int word, int value)
{
    int status;
    if (!WAIT_READY(bus) || address < 0x50 || address > 0x57 ||
        word < 0 || word > 255 || value < 0 || value > 255)
        return -1;
    status = write_pair(bus, address, word, value);
    return status ? status : WAIT(bus, 5);
}

int crisp_at24c02_read(const struct crisp_i2c_bus *bus, int address, int word)
{
    unsigned char value;
    int status;
    if (address < 0x50 || address > 0x57 || word < 0 || word > 255)
        return -1;
    status = read_registers(bus, address, word, &value, 1);
    return status ? status : value;
}
#endif
