/* SPDX-License-Identifier: MIT */
#ifndef CRISP_DS1307_H
#define CRISP_DS1307_H

#include "crisp/i2c_peripherals.h"

#define CRISP_DS1307_RAM_SIZE 56

enum crisp_ds1307_output {
    CRISP_DS1307_OUTPUT_LOW = 0, CRISP_DS1307_OUTPUT_HIGH = 0x80,
    CRISP_DS1307_SQUARE_1_HZ = 0x10, CRISP_DS1307_SQUARE_4096_HZ,
    CRISP_DS1307_SQUARE_8192_HZ, CRISP_DS1307_SQUARE_32768_HZ
};

/* Fields follow CRISP_RTC_* order. Weekday is caller-managed (1..7), and
 * year is relative to 2000. Reading normalizes 12-hour time to 0..23.
 * Setting the complete timestamp also starts the oscillator. */
int crisp_ds1307_read(const struct crisp_i2c_bus *, unsigned char fields[CRISP_RTC_FIELDS]);
int crisp_ds1307_set(const struct crisp_i2c_bus *, const unsigned char fields[CRISP_RTC_FIELDS]);
/* Running returns 1 or 0. I/O errors return negative status. */
int crisp_ds1307_running(const struct crisp_i2c_bus *);
int crisp_ds1307_set_running(const struct crisp_i2c_bus *, int running);
int crisp_ds1307_square_wave(const struct crisp_i2c_bus *, enum crisp_ds1307_output);
/* RAM offsets are 0..55. A zero-byte transfer is a no-op. */
int crisp_ds1307_ram_read(const struct crisp_i2c_bus *, int offset, unsigned char *, int size);
int crisp_ds1307_ram_write(const struct crisp_i2c_bus *, int offset, const unsigned char *, int size);

#endif
