/* SPDX-License-Identifier: MIT */
#ifndef CRISP_LCD_CONSOLE_H
#define CRISP_LCD_CONSOLE_H

#include <crisp/hd44780.h>

struct crisp_lcd_console {
    int active;
    int error;
};

static int lcd_console_select(struct crisp_lcd_console *console, int enabled)
{
    if (enabled && !console->active)
        console->error = 0;
    console->active = enabled;
    return enabled ? 0 : console->error;
}

static int lcd_console_write(struct crisp_lcd_console *console,
    const struct crisp_hd44780 *lcd, const char *text, int length)
{
    int i;
    if (!console->active)
        return 0;
    for (i = 0; i < length && !console->error; ++i) {
        unsigned char octet = (unsigned char)text[i];
        if (octet != '\r' && octet != '\n')
            console->error = crisp_hd44780_put(lcd, octet);
    }
    return 1;
}

#endif
