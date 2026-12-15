/* SPDX-License-Identifier: MIT */
#include "crisp/ds1307.h"

#define ADDRESS 0x68
#define RAM_BASE 8
#define HALT 0x80

static int read_registers(const struct crisp_i2c_bus *bus, unsigned char reg,
                          unsigned char *values, int size)
{
    if (!bus || !bus->exchange) return -1;
    return bus->exchange(bus->context, ADDRESS, &reg, 1, values, size);
}

static int write_byte(const struct crisp_i2c_bus *bus, unsigned char reg, unsigned char value)
{
    unsigned char frame[2];
    if (!bus || !bus->exchange) return -1;
    frame[0] = reg;
    frame[1] = value;
    return bus->exchange(bus->context, ADDRESS, frame, 2, 0, 0);
}

static int from_bcd(unsigned char value)
{
    unsigned int high = value >> 4, low = value & 15;
    return high > 9 || low > 9 ? -1 : (int)(high * 10 + low);
}

static int valid_fields(const unsigned char *fields)
{
    static const unsigned char days[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    int month = fields[CRISP_RTC_MONTH], year = fields[CRISP_RTC_YEAR];
    if (month < 1 || month > 12 || year > 99) return 0;
    return fields[CRISP_RTC_SECONDS] <= 59 && fields[CRISP_RTC_MINUTES] <= 59 &&
        fields[CRISP_RTC_HOURS] <= 23 && fields[CRISP_RTC_WEEKDAY] >= 1 &&
        fields[CRISP_RTC_WEEKDAY] <= 7 && fields[CRISP_RTC_DAY] >= 1 &&
        fields[CRISP_RTC_DAY] <= days[month - 1] + (month == 2 && year % 4 == 0);
}

int crisp_ds1307_read(const struct crisp_i2c_bus *bus, unsigned char fields[CRISP_RTC_FIELDS])
{
    static const unsigned char mask[] = {0x7f, 0x7f, 0x3f, 7, 0x3f, 0x1f, 0xff};
    unsigned char raw[CRISP_RTC_FIELDS], values[CRISP_RTC_FIELDS];
    int i, status, value;
    if (!fields) return -1;
    status = read_registers(bus, 0, raw, CRISP_RTC_FIELDS);
    if (status) return status;
    for (i = 0; i < CRISP_RTC_FIELDS; ++i) {
        if (i == CRISP_RTC_HOURS && (raw[i] & 0x40)) {
            value = from_bcd(raw[i] & 0x1f);
            if (value < 1 || value > 12) return -1;
            value = value % 12 + ((raw[i] & 0x20) ? 12 : 0);
        } else {
            value = from_bcd(raw[i] & mask[i]);
            if (value < 0) return -1;
        }
        values[i] = (unsigned char)value;
    }
    if (!valid_fields(values)) return -1;
    for (i = 0; i < CRISP_RTC_FIELDS; ++i) fields[i] = values[i];
    return 0;
}

int crisp_ds1307_set(const struct crisp_i2c_bus *bus, const unsigned char fields[CRISP_RTC_FIELDS])
{
    unsigned char frame[CRISP_RTC_FIELDS + 1];
    int i;
    if (!bus || !bus->exchange || !fields || !valid_fields(fields)) return -1;
    frame[0] = 0;
    for (i = 0; i < CRISP_RTC_FIELDS; ++i) frame[i + 1] = fields[i] / 10 * 16 + fields[i] % 10;
    return bus->exchange(bus->context, ADDRESS, frame, sizeof(frame), 0, 0);
}

int crisp_ds1307_running(const struct crisp_i2c_bus *bus)
{
    unsigned char seconds;
    int status = read_registers(bus, 0, &seconds, 1);
    return status ? status : !(seconds & HALT);
}

int crisp_ds1307_set_running(const struct crisp_i2c_bus *bus, int running)
{
    unsigned char seconds;
    int status = read_registers(bus, 0, &seconds, 1);
    if (status || (!(seconds & HALT) == !!running)) return status;
    return write_byte(bus, 0, seconds ^ HALT);
}

int crisp_ds1307_square_wave(const struct crisp_i2c_bus *bus, enum crisp_ds1307_output mode)
{
    if (mode != CRISP_DS1307_OUTPUT_LOW && mode != CRISP_DS1307_OUTPUT_HIGH &&
        (mode < CRISP_DS1307_SQUARE_1_HZ || mode > CRISP_DS1307_SQUARE_32768_HZ)) return -1;
    return write_byte(bus, 7, (unsigned char)mode);
}

static int valid_ram(int offset, int size)
{
    return offset >= 0 && size >= 0 && offset <= CRISP_DS1307_RAM_SIZE &&
        size <= CRISP_DS1307_RAM_SIZE - offset;
}

int crisp_ds1307_ram_read(const struct crisp_i2c_bus *bus, int offset, unsigned char *bytes, int size)
{
    if (!valid_ram(offset, size) || (!bytes && size)) return -1;
    return size ? read_registers(bus, (unsigned char)(RAM_BASE + offset), bytes, size) : 0;
}

int crisp_ds1307_ram_write(const struct crisp_i2c_bus *bus, int offset, const unsigned char *bytes, int size)
{
    unsigned char frame[CRISP_DS1307_RAM_SIZE + 1];
    int i;
    if (!bus || !bus->exchange || !valid_ram(offset, size) || (!bytes && size)) return -1;
    if (!size) return 0;
    frame[0] = (unsigned char)(RAM_BASE + offset);
    for (i = 0; i < size; ++i) frame[i + 1] = bytes[i];
    return bus->exchange(bus->context, ADDRESS, frame, size + 1, 0, 0);
}
