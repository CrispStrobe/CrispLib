/* SPDX-License-Identifier: MIT */
#ifndef CRISP_I2C_PERIPHERALS_H
#define CRISP_I2C_PERIPHERALS_H

/* Exchange uses a repeated START between write/read phases. Buffers belong
 * to the caller; a zero length permits a null pointer for that buffer.
 * Block-write transports support both lengths zero as a write-address-only
 * probe and return -3 for NACK. Other transports may reject that probe.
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
/* Set 2000..2099 in one transfer of eight octets, including register pointer.
 * Weekday 0 calculates Sunday = 1, or pass your own weekday 1..7. Reject invalid Gregorian dates before
 * I/O. A transfer failure may leave a partially changed clock. The
 * oscillator-stop flag is preserved and can be acknowledged separately. */
int crisp_ds3231_set_datetime(const struct crisp_i2c_bus *, int year, int month,
    int day, int weekday, int hour, int minute, int second);
int crisp_ds3231_oscillator_stopped(const struct crisp_i2c_bus *);
int crisp_ds3231_clear_oscillator_flag(const struct crisp_i2c_bus *);
int crisp_ds3231_temperature(const struct crisp_i2c_bus *, int *quarters);

/* Time and clock-halt state captured in one DS1307 transaction.
 * Hours are returned in 24-hour form. Output is unchanged on failure. */
struct crisp_ds1307_clock {
    unsigned char fields[CRISP_RTC_FIELDS];
    int halted;
};
int crisp_ds1307_read(const struct crisp_i2c_bus *, struct crisp_ds1307_clock *);
/* Set a date in 2000..2099 and start the oscillator. A weekday of 0
 * calculates Sunday=1. A bus error may leave the clock partly written. */
int crisp_ds1307_set_datetime(const struct crisp_i2c_bus *, int year, int month,
    int day, int weekday, int hour, int minute, int second);

/* MCP23017 port A (0) or B (1), BANK=0 register layout, 7-bit address
 * 0x20..0x27. A set direction bit selects an input. A set pull-up bit
 * enables that port pin's pull-up. A failed configure may change direction
 * or pull-ups. Read returns live pins, while write changes output latches. */
int crisp_mcp23017_configure_port(const struct crisp_i2c_bus *, int address,
    int port, int inputs, int pullups);
int crisp_mcp23017_read_port(const struct crisp_i2c_bus *, int address, int port);
int crisp_mcp23017_write_port(const struct crisp_i2c_bus *, int address,
    int port, int value);

/* Volatile normal-mode DAC write and current register readback. */
int crisp_mcp4725_write(const struct crisp_i2c_bus *, int address, int code);
int crisp_mcp4725_read(const struct crisp_i2c_bus *, int address);

/* A 256-byte AT24C02C. Addresses are 0x50..0x57 and word offsets 0..255.
 * Byte writes wait 5 ms after STOP. The WP pin can inhibit a write even
 * after the transfer was acknowledged. Read back when verification matters. */
int crisp_at24c02_write(const struct crisp_i2c_bus *, int address, int word, int value);
int crisp_at24c02_read(const struct crisp_i2c_bus *, int address, int word);

/* Block transfers accept 0..256 bytes within the device. An empty transfer
 * permits a null buffer and offset 256. bytes_done is required and separate
 * from the buffer. A failed read leaves the unreported suffix unchanged.
 * A write counts a page only once it ACKs the readiness probe. A failed
 * page may have changed; the WP pin still requires readback to verify data.
 * The bus must support up to eight read octets, nine write octets, and the
 * address-only probe. The caller serializes access during the operation. */
int crisp_at24c02_read_block(const struct crisp_i2c_bus *, int address,
    int word, unsigned char *data, int length, int *bytes_done);
int crisp_at24c02_write_block(const struct crisp_i2c_bus *, int address,
    int word, const unsigned char *data, int length, int *bytes_done);

#endif
