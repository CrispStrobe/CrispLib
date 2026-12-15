/* SPDX-License-Identifier: MIT */
#include "crisp/hd44780_gpio.h"

static int valid(const struct crisp_lcd4 *lcd)
{
    return lcd && lcd->write_nibble && lcd->delay_us;
}

static int send(const struct crisp_lcd4 *lcd, int rs, unsigned char value, unsigned int delay)
{
    int status;
    if (!valid(lcd)) return -1;
    status = lcd->write_nibble(lcd->context, rs, value >> 4);
    if (!status) status = lcd->write_nibble(lcd->context, rs, value & 15);
    if (!status) lcd->delay_us(lcd->context, delay);
    return status;
}

int crisp_lcd4_command(const struct crisp_lcd4 *lcd, unsigned char command)
{
    return send(lcd, 0, command, command > 0 && command <= 3 ? 2000 : 50);
}

int crisp_lcd4_put(const struct crisp_lcd4 *lcd, unsigned char character)
{
    return send(lcd, 1, character, 50);
}

int crisp_lcd4_begin(const struct crisp_lcd4 *lcd)
{
    static const unsigned char init[] = {0x28, 8, 1, 6, 12};
    int i, status = 0;
    if (!valid(lcd)) return -1;
    lcd->delay_us(lcd->context, 45000u);
    for (i = 0; i < 4 && !status; ++i) {
        status = lcd->write_nibble(lcd->context, 0, i == 3 ? 2 : 3);
        if (!status) lcd->delay_us(lcd->context, i == 0 ? 5000 : 150);
    }
    for (i = 0; i < (int)sizeof init && !status; ++i) status = crisp_lcd4_command(lcd, init[i]);
    return status;
}

int crisp_lcd4_cursor(const struct crisp_lcd4 *lcd, int column, int row)
{
    if (column < 0 || column >= 16 || row < 0 || row > 1) return -1;
    return crisp_lcd4_command(lcd, (unsigned char)(0x80 + row * 0x40 + column));
}

int crisp_lcd4_entry_mode(const struct crisp_lcd4 *lcd, int increment, int shift)
{
    if ((increment != 0 && increment != 1) || (shift != 0 && shift != 1)) return -1;
    return crisp_lcd4_command(lcd, (unsigned char)(4 | (increment << 1) | shift));
}

int crisp_lcd4_glyph(const struct crisp_lcd4 *lcd, int slot, const unsigned char rows[8])
{
    int i, status;
    if (!rows || slot < 0 || slot > 7) return -1;
    status = crisp_lcd4_command(lcd, (unsigned char)(0x40 + slot * 8));
    for (i = 0; i < 8 && !status; ++i) status = crisp_lcd4_put(lcd, rows[i] & 31);
    return status;
}
