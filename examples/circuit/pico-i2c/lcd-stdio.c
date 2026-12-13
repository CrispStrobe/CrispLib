/* SPDX-License-Identifier: MIT */
#include <pico/stdio/driver.h>

#ifdef CRISP_RP2040_OLED_STDOUT
#define display_write crisp_oled_console_write
#define display_route crisp_rp2040_oled_stdout_route
#else
#define display_write crisp_lcd_console_write
#define display_route crisp_rp2040_lcd_stdout_route
#endif

extern int display_write(const char *, int);

static void display_out_chars(const char *text, int length)
{
    display_write(text, length);
}

static stdio_driver_t display_driver = {.out_chars = display_out_chars};

void display_route(int enable)
{
    if (enable) {
        stdio_set_driver_enabled(&display_driver, true);
        stdio_filter_driver(&display_driver);
    } else {
        stdio_filter_driver(NULL);
        stdio_set_driver_enabled(&display_driver, false);
    }
}
