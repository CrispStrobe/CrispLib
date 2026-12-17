/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_devices.h>
#include <crisp/ssd1306_canvas.h>

#if defined(CRISP_AVR_ACK_FONT)
extern int crisp_avr_glyph_row(int index);
#else
#ifdef __AVR__
#include <avr/pgmspace.h>
#define CRISP_GLYPH_STORAGE PROGMEM
#endif
#include "ssd1306_font.h"
#endif

static unsigned char glyph_row(int glyph, int row)
{
#if defined(CRISP_AVR_ACK_FONT)
    return (unsigned char)crisp_avr_glyph_row(glyph * 8 + row);
#elif defined(__AVR__)
    return pgm_read_byte(&glyphs[glyph][row]);
#else
    return glyphs[glyph][row];
#endif
}


static int begin(struct crisp_ssd1306_canvas *display, const struct crisp_i2c_bus *bus,
    int address, int column, int (*init)(const struct crisp_i2c_bus *, int))
{
    int status;
    if (!display)
        return -1;
    display->bus = 0;
    if (column < 0 || column > 4)
        return -1;
    status = init(bus, address);
    if (status)
        return status;
    display->address = address;
    display->column = column;
    display->bus = bus;
    return crisp_ssd1306_canvas_fill(display, 0);
}

int crisp_ssd1306_canvas_begin(struct crisp_ssd1306_canvas *display,
    const struct crisp_i2c_bus *bus, int address)
{
    return begin(display, bus, address, 0, crisp_ssd1306_init);
}

int crisp_sh1106_canvas_begin(struct crisp_ssd1306_canvas *display,
    const struct crisp_i2c_bus *bus, int address, int column)
{
    return begin(display, bus, address, column, crisp_sh1106_init);
}

int crisp_ssd1306_canvas_fill(struct crisp_ssd1306_canvas *display, int ink)
{
    int i;
    if (!display || !display->bus || (ink != 0 && ink != 1))
        return -1;
    for (i = 0; i < CRISP_SSD1306_FRAME_BYTES; ++i)
        display->frame[i] = ink ? 255 : 0;
    return 0;
}

int crisp_ssd1306_canvas_pixel(struct crisp_ssd1306_canvas *display, int x, int y, int ink)
{
    unsigned char *column, mask;
    if (!display || !display->bus || x < 0 || x >= CRISP_SSD1306_WIDTH ||
        y < 0 || y >= CRISP_SSD1306_HEIGHT || (ink != 0 && ink != 1))
        return -1;
    column = display->frame + y / 8 * CRISP_SSD1306_WIDTH + x;
    mask = (unsigned char)(1U << (y % 8));
    if (ink)
        *column |= mask;
    else
        *column &= (unsigned char)~mask;
    return 0;
}

static void draw_glyph(struct crisp_ssd1306_canvas *display, int x, int y,
    unsigned char ch, int ink)
{
    int row, column;
    int glyph = (ch >= 32 && ch <= 126 ? ch : '?') - 32;
    for (row = 0; row < CRISP_SSD1306_GLYPH_SIZE && y + row < CRISP_SSD1306_HEIGHT; ++row) {
        unsigned char bits = glyph_row(glyph, row);
        int pixel_y = y + row;
        unsigned char mask = (unsigned char)(1U << (pixel_y % 8));
        unsigned char *pixels = display->frame + pixel_y / 8 * CRISP_SSD1306_WIDTH + x;
        for (column = 0; column < CRISP_SSD1306_GLYPH_SIZE && x + column < CRISP_SSD1306_WIDTH; ++column) {
            if (bits & (1U << column)) {
                if (ink)
                    pixels[column] |= mask;
                else
                    pixels[column] &= (unsigned char)~mask;
            }
        }
    }
}

int crisp_ssd1306_canvas_text(struct crisp_ssd1306_canvas *display, int x, int y,
    const char *text, int length, int ink)
{
    if (!display || !display->bus || !text || length < 0 ||
        x < 0 || x >= CRISP_SSD1306_WIDTH || y < 0 || y >= CRISP_SSD1306_HEIGHT ||
        (ink != 0 && ink != 1))
        return -1;
    while (length-- > 0 && x < CRISP_SSD1306_WIDTH) {
        draw_glyph(display, x, y, (unsigned char)*text++, ink);
        x += CRISP_SSD1306_GLYPH_SIZE;
    }
    return 0;
}

int crisp_ssd1306_canvas_show(const struct crisp_ssd1306_canvas *display)
{
    if (!display || !display->bus)
        return -1;
    return crisp_oled_write_pages(display->bus, display->address, display->column, display->frame);
}
