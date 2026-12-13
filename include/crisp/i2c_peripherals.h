/* SPDX-License-Identifier: MIT */
#ifndef CRISP_I2C_PERIPHERALS_H
#define CRISP_I2C_PERIPHERALS_H

/* Exchange uses a repeated START between write/read phases. Buffers belong
 * to the caller; a zero length permits a null pointer for that buffer.
 * Return zero for success or a negative transport status. */
struct crisp_i2c_bus {
    void *context;
    int (*exchange)(void *, int, const unsigned char *, int, unsigned char *, int);
    int (*delay_ms)(void *, int);
};

enum crisp_ds3231_field {
    CRISP_RTC_SECONDS, CRISP_RTC_MINUTES, CRISP_RTC_HOURS, CRISP_RTC_WEEKDAY,
    CRISP_RTC_DAY, CRISP_RTC_MONTH, CRISP_RTC_YEAR, CRISP_RTC_FIELDS
};

/* Decode in place for small ports that own and invalidate their snapshot. */
int crisp_ds3231_decode(unsigned char raw[CRISP_RTC_FIELDS]);

/* Read all seven time registers in one transaction. Hours return 0..23,
 * weekday is 1..7 and year is 0..99 for 2000..2099. */
int crisp_ds3231_snapshot(const struct crisp_i2c_bus *, unsigned char fields[CRISP_RTC_FIELDS]);
int crisp_ds3231_set_field(const struct crisp_i2c_bus *, int field, int value);
int crisp_ds3231_oscillator_stopped(const struct crisp_i2c_bus *);
int crisp_ds3231_clear_oscillator_flag(const struct crisp_i2c_bus *);
int crisp_ds3231_temperature(const struct crisp_i2c_bus *, int *quarters);

/* Volatile normal-mode DAC write and current register readback. */
int crisp_mcp4725_write(const struct crisp_i2c_bus *, int address, int code);
int crisp_mcp4725_read(const struct crisp_i2c_bus *, int address);

/* A 256-byte AT24C02C. Addresses are 0x50..0x57 and word offsets 0..255.
 * Byte writes wait 5 ms after STOP. The WP pin can inhibit a write even
 * after the transfer was acknowledged. Read back when verification matters. */
int crisp_at24c02_write(const struct crisp_i2c_bus *, int address, int word, int value);
int crisp_at24c02_read(const struct crisp_i2c_bus *, int address, int word);

#endif
