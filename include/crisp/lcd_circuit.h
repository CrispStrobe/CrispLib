/* SPDX-License-Identifier: MIT */
#ifndef CRISP_LCD_CIRCUIT_H
#define CRISP_LCD_CIRCUIT_H

#include <crisp/hd44780.h>

/* Bind the display to the current Circuit provider. The bus is
 * SCL * 128 + SDA. Coordinates are zero-based, column before row.
 * Write and print accept up to 80 bytes per call.
 * The operations return 0 on success or the first negative status. */
int crisp_lcd_begin(int bus, int address, int geometry, int backlight);
int crisp_lcd_clear(void);
int crisp_lcd_set_cursor(int column, int row);
int crisp_lcd_write(const char *text, int length);
int crisp_lcd_print(const char *text);

#endif
