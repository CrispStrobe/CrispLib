/* SPDX-License-Identifier: MIT */
#ifndef CRISP_HD44780_GPIO_H
#define CRISP_HD44780_GPIO_H

/* HD44780 with R/W grounded. write_nibble sets RS and D4..D7 and pulses E.
 * It returns zero on success or a negative transport error. */
struct crisp_lcd4 {
    void *context;
    int (*write_nibble)(void *, int rs, unsigned char nibble);
    void (*delay_us)(void *, unsigned int);
};

int crisp_lcd4_begin(const struct crisp_lcd4 *);
int crisp_lcd4_command(const struct crisp_lcd4 *, unsigned char command);
int crisp_lcd4_put(const struct crisp_lcd4 *, unsigned char character);
int crisp_lcd4_cursor(const struct crisp_lcd4 *, int column, int row);
/* Each flag is 0 or 1. Increment moves toward the right. Shift moves
 * the visible display in the opposite direction after each DDRAM write. */
int crisp_lcd4_entry_mode(const struct crisp_lcd4 *, int increment, int shift);
/* After defining a glyph, call cursor() to select a DDRAM position again. */
int crisp_lcd4_glyph(const struct crisp_lcd4 *, int slot, const unsigned char rows[8]);

#endif
