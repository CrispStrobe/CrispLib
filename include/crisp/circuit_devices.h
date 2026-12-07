/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CIRCUIT_DEVICES_H
#define CRISP_CIRCUIT_DEVICES_H

#include <crisp/i2c_peripherals.h>

/* Read one reading in whole lux in continuous high-resolution mode, MTreg 69. */
int crisp_bh1750_start(const struct crisp_i2c_bus *, int address);
int crisp_bh1750_lux(const struct crisp_i2c_bus *, int address, unsigned *lux);

/* Return raw angle, filtered angle, status, AGC, or magnitude (selectors 0..4). */
int crisp_as5600_read(const struct crisp_i2c_bus *, int selector);

/* Initialize a 128x64 internal-charge-pump display in page addressing mode.
 * Write an exact span of caller-owned column bytes within one page. */
int crisp_ssd1306_init(const struct crisp_i2c_bus *, int address);
int crisp_ssd1306_page(const struct crisp_i2c_bus *, int address, int page,
    int column, const unsigned char *, int count);

/* Transfer eight 128-byte pages after initialization. The bus must support
 * a 129-byte write (control byte followed by one page). */
int crisp_ssd1306_write_frame(const struct crisp_i2c_bus *, int address, const unsigned char *frame);

/* Shared panel transfer in page addressing mode. Start at column 0 for
 * SSD1306 and at the visible window's column 0..4 for SH1106. */
int crisp_oled_write_pages(const struct crisp_i2c_bus *, int address, int column,
    const unsigned char *frame);

/* Initialize a 128x64 SH1106 module with the internal DC-DC supply. */
int crisp_sh1106_init(const struct crisp_i2c_bus *, int address);

struct crisp_bmp280_sample {
    int centidegrees;
    unsigned decapascals;
};
/* Start normal x1 temperature/pressure measurements and wait for the first sample. */
int crisp_bmp280_start(const struct crisp_i2c_bus *, int address);
int crisp_bmp280_read(const struct crisp_i2c_bus *, int address, struct crisp_bmp280_sample *);

/* Return the duty percentage for a 20 ms frame on a whole-ms output backend. */
int crisp_servo_duty(int pulse_ms);

#endif
