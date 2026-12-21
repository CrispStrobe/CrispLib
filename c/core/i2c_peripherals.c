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

#ifndef CRISP_I2C_EXTENDED_DEVICES_ONLY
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

/* Count from 2000-01-01 (Saturday). An unsigned 16-bit count fits
 * every date through 2099, including 25 leap days. */
#endif

static int weekday_for_date(int year, int month, int day)
{
    static const unsigned short before_month[] = {0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334};
    unsigned offset = (unsigned)(year - 2000);
    unsigned days = offset * 365U + (offset + 3U) / 4U;
    days += before_month[month - 1] + (month > 2 && offset % 4U == 0) + (unsigned)(day - 1);
    return (int)((days + 6U) % 7U) + 1;
}

int crisp_ds3231_set_datetime(const struct crisp_i2c_bus *bus, int year, int month,
    int day, int weekday, int hour, int minute, int second)
{
    static const unsigned char days[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    unsigned char frame[CRISP_RTC_FIELDS + 1];
    int i, month_days;

    if (!TRANSFER_READY(bus) || year < 2000 || year > 2099 ||
        !field_valid(CRISP_RTC_MONTH, month) || weekday < 0 || weekday > 7 ||
        !field_valid(CRISP_RTC_HOURS, hour) || !field_valid(CRISP_RTC_MINUTES, minute) ||
        !field_valid(CRISP_RTC_SECONDS, second))
        return -1;

    month_days = days[month - 1] + (month == 2 && year % 4 == 0);
    if (day < 1 || day > month_days)
        return -1;

    frame[0] = 0;
    frame[1] = (unsigned char)second;
    frame[2] = (unsigned char)minute;
    frame[3] = (unsigned char)hour;
    frame[4] = (unsigned char)(weekday ? weekday : weekday_for_date(year, month, day));
    frame[5] = (unsigned char)day;
    frame[6] = (unsigned char)month;
    frame[7] = (unsigned char)(year - 2000);
    for (i = 1; i <= CRISP_RTC_FIELDS; ++i)
        frame[i] = (unsigned char)(frame[i] / 10 * 16 + frame[i] % 10);
    return TRANSFER(bus, DS3231_ADDRESS, frame, CRISP_RTC_FIELDS + 1, 0, 0);
}

int crisp_ds1307_read(const struct crisp_i2c_bus *bus,
    struct crisp_ds1307_clock *clock)
{
    struct crisp_ds1307_clock reading;
    int status, field;
    if (!clock)
        return -1;
    status = read_registers(bus, 0x68, 0, reading.fields, CRISP_RTC_FIELDS);
    if (status)
        return status;
    reading.halted = (reading.fields[CRISP_RTC_SECONDS] & 0x80) != 0;
    status = crisp_ds3231_decode(reading.fields);
    if (status)
        return status;
    for (field = 0; field < CRISP_RTC_FIELDS; ++field)
        clock->fields[field] = reading.fields[field];
    clock->halted = reading.halted;
    return 0;
}

int crisp_ds1307_set_datetime(const struct crisp_i2c_bus *bus, int year, int month,
    int day, int weekday, int hour, int minute, int second)
{
    /* The seven clock registers have the same BCD layout. A 24-hour seconds
     * write also clears CH on the DS1307. */
    return crisp_ds3231_set_datetime(bus, year, month, day, weekday, hour, minute, second);
}

#ifndef CRISP_I2C_EXTENDED_DEVICES_ONLY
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
#endif

#if !defined(CRISP_I2C_RTC_ONLY) && !defined(CRISP_I2C_EXTENDED_DEVICES_ONLY)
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

#if !defined(CRISP_I2C_RTC_ONLY) && !defined(CRISP_I2C_DAC_ONLY) && !defined(CRISP_I2C_EXTENDED_DEVICES_ONLY)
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

#define AT24C02_PAGE_BYTES 8
#define AT24C02_NACK (-3)

static int at24c02_range(int address, int word, int length)
{
    return address >= 0x50 && address <= 0x57 &&
        word >= 0 && word <= 256 && length >= 0 && length <= 256 - word;
}

int crisp_at24c02_read_block(const struct crisp_i2c_bus *bus, int address,
    int word, unsigned char *data, int length, int *bytes_done)
{
    unsigned char chunk[AT24C02_PAGE_BYTES];
    int size, status, i;
    if (!bytes_done)
        return -1;
    *bytes_done = 0;
    if (!at24c02_range(address, word, length) ||
        (length && (!TRANSFER_READY(bus) || !data)))
        return -1;
    while (*bytes_done < length) {
        size = length - *bytes_done;
        if (size > AT24C02_PAGE_BYTES)
            size = AT24C02_PAGE_BYTES;
        status = read_registers(bus, address, word + *bytes_done, chunk, size);
        if (status)
            return status;
        for (i = 0; i < size; ++i)
            data[*bytes_done + i] = chunk[i];
        *bytes_done += size;
    }
    return 0;
}

static int at24c02_wait_ready(const struct crisp_i2c_bus *bus, int address)
{
    int ms, status;
    for (ms = 0; ; ++ms) {
        status = TRANSFER(bus, address, 0, 0, 0, 0);
        if (status != AT24C02_NACK || ms == 5)
            return status;
        status = WAIT(bus, 1);
        if (status)
            return status;
    }
}

int crisp_at24c02_write_block(const struct crisp_i2c_bus *bus, int address,
    int word, const unsigned char *data, int length, int *bytes_done)
{
    unsigned char frame[1 + AT24C02_PAGE_BYTES];
    int offset, size, remaining, status, i;
    if (!bytes_done)
        return -1;
    *bytes_done = 0;
    if (!at24c02_range(address, word, length) ||
        (length && (!TRANSFER_READY(bus) || !WAIT_READY(bus) || !data)))
        return -1;
    while (*bytes_done < length) {
        offset = word + *bytes_done;
        size = AT24C02_PAGE_BYTES - offset % AT24C02_PAGE_BYTES;
        remaining = length - *bytes_done;
        if (size > remaining)
            size = remaining;
        frame[0] = (unsigned char)offset;
        for (i = 0; i < size; ++i)
            frame[i + 1] = data[*bytes_done + i];
        status = TRANSFER(bus, address, frame, size + 1, 0, 0);
        if (!status)
            status = at24c02_wait_ready(bus, address);
        if (status)
            return status;
        *bytes_done += size;
    }
    return 0;
}

#endif

static int mcp23017_port_valid(int address, int port)
{
    return address >= 0x20 && address <= 0x27 && (port == 0 || port == 1);
}

int crisp_mcp23017_configure_port(const struct crisp_i2c_bus *bus, int address,
    int port, int inputs, int pullups)
{
    int status;
    if (!mcp23017_port_valid(address, port) ||
        inputs < 0 || inputs > 255 || pullups < 0 || pullups > 255)
        return -1;
    status = write_pair(bus, address, 0x0c + port, pullups);
    return status ? status : write_pair(bus, address, port, inputs);
}

int crisp_mcp23017_read_port(const struct crisp_i2c_bus *bus, int address, int port)
{
    unsigned char value;
    int status;
    if (!mcp23017_port_valid(address, port))
        return -1;
    status = read_registers(bus, address, 0x12 + port, &value, 1);
    return status ? status : value;
}

int crisp_mcp23017_write_port(const struct crisp_i2c_bus *bus, int address,
    int port, int value)
{
    if (!mcp23017_port_valid(address, port) || value < 0 || value > 255)
        return -1;
    return write_pair(bus, address, 0x14 + port, value);
}
