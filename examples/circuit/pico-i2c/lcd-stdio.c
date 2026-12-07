/* SPDX-License-Identifier: MIT */
#include <pico/stdio/driver.h>

extern int crisp_lcd_console_write(const char *, int);

static void lcd_out_chars(const char *text, int length)
{
    crisp_lcd_console_write(text, length);
}

static stdio_driver_t lcd_driver = {.out_chars = lcd_out_chars};

void crisp_rp2040_lcd_stdout_route(int enable)
{
    if (enable) {
        stdio_set_driver_enabled(&lcd_driver, true);
        stdio_filter_driver(&lcd_driver);
    } else {
        stdio_filter_driver(NULL);
        stdio_set_driver_enabled(&lcd_driver, false);
    }
}
