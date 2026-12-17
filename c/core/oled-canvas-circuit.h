/* SPDX-License-Identifier: MIT */
/* Shared buffered OLED service. Each port supplies the SCL and SDA pins
 * and binds the I²C transport before the application starts. */
#include <crisp/circuit.h>
#include <crisp/ssd1306_canvas.h>

#ifndef CRISP_OLED_EXTERNAL_BUS
static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus bytes;
#endif
static struct crisp_ssd1306_canvas display;

#ifndef CRISP_ACK_SERVICE
static int capture, cursor_x, cursor_y, cursor_ink;

int crisp_oled_console_write(const char *text, int length)
{
    if (!capture)
        return 0;
    while (length-- > 0 && cursor_x < CRISP_SSD1306_WIDTH) {
        if (*text != '\r' && *text != '\n') {
            crisp_ssd1306_canvas_text(&display, cursor_x, cursor_y, text, 1, cursor_ink);
            cursor_x += 8;
        }
        ++text;
    }
    return 1;
}

static int console_route(int enable, int x, int y, int ink)
{
    if (!enable && !x && !y && !ink) {
        capture = 0;
        return 0;
    }
    if (enable != 1 || !display.bus || x < 0 || x >= CRISP_SSD1306_WIDTH ||
        y < 0 || y >= CRISP_SSD1306_HEIGHT || (ink != 0 && ink != 1))
        return -1;
    cursor_x = x;
    cursor_y = y;
    cursor_ink = ink;
    capture = 1;
    return 0;
}
#endif

int clcircuit(int service, int a, int b, int c, int d)
{
    char glyph;
    switch (service) {
    case CL_CIRCUIT_OLED_BEGIN:
        if (a != SCL * 128 + SDA || (c != 0 && c != 1) || (!c && d))
            return -1;
#ifndef CRISP_ACK_SERVICE
        capture = 0;
#endif
        return c ? crisp_sh1106_canvas_begin(&display, &bus, b, d) :
            crisp_ssd1306_canvas_begin(&display, &bus, b);
    case CL_CIRCUIT_OLED_FILL:
        return b || c || d ? -1 : crisp_ssd1306_canvas_fill(&display, a);
    case CL_CIRCUIT_OLED_GLYPH:
        if (d < 0 || d > 255)
            return -1;
        glyph = (char)(unsigned char)d;
        return crisp_ssd1306_canvas_text(&display, a, b, &glyph, 1, c);
    case CL_CIRCUIT_OLED_PIXEL:
        return d ? -1 : crisp_ssd1306_canvas_pixel(&display, a, b, c);
    case CL_CIRCUIT_OLED_SHOW:
        return a || b || c || d ? -1 : crisp_ssd1306_canvas_show(&display);
#ifndef CRISP_ACK_SERVICE
    case CL_CIRCUIT_OLED_CONSOLE:
        return console_route(a, b, c, d);
#endif
    default:
        return -1;
    }
}
