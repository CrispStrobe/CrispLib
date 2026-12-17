/* SPDX-License-Identifier: MIT */
#ifndef CRISP_HD44780_H
#define CRISP_HD44780_H
#include <crisp/pcf8574.h>

/* HD44780 in four-bit mode. PCF8574 pins P0, P1, P2, P3
 * connect to RS, R/W, E and active-high backlight. P4..P7 are D4..D7.
 * The delay callback must use at least the requested milliseconds.
 * It receives the byte bus context. Operations return zero on success
 * or stop at the first bus/delay error. Reinitialize after a failed write
 * before relying on nibble alignment. */
struct crisp_hd44780 {
    const struct crisp_i2c_byte_bus *bus;
    int address;
    int backlight;
    int (*delay_ms)(void *context, int milliseconds);
};

enum crisp_hd44780_geometry {
    CRISP_LCD_16X2 = 0,
    CRISP_LCD_20X4 = 1
};

/* Set the backpack backlight with E low. Leave the cursor and DDRAM alone. */
int crisp_hd44780_backlight(struct crisp_hd44780 *, int enabled);
int crisp_hd44780_init(const struct crisp_hd44780 *lcd);
int crisp_hd44780_clear(const struct crisp_hd44780 *lcd);
int crisp_hd44780_seek(const struct crisp_hd44780 *lcd, int row, int column);
int crisp_hd44780_seek_geometry(const struct crisp_hd44780 *lcd,
    enum crisp_hd44780_geometry geometry, int row, int column);
int crisp_hd44780_put(const struct crisp_hd44780 *lcd, int octet);
/* Write a NUL-terminated string at the current cursor position.
 * The display's character ROM determines how each byte renders. */
int crisp_hd44780_text(const struct crisp_hd44780 *lcd, const char *text);

#endif
