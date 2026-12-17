/* SPDX-License-Identifier: MIT */
#ifndef CRISP_SSD1306_CANVAS_H
#define CRISP_SSD1306_CANVAS_H

#include <crisp/i2c_peripherals.h>

#define CRISP_SSD1306_WIDTH 128
#define CRISP_SSD1306_HEIGHT 64
#define CRISP_SSD1306_GLYPH_SIZE 8
#define CRISP_SSD1306_FRAME_BYTES (CRISP_SSD1306_WIDTH * (CRISP_SSD1306_HEIGHT / 8))

struct crisp_ssd1306_canvas {
    const struct crisp_i2c_bus *bus;
    int address;
    unsigned char frame[CRISP_SSD1306_FRAME_BYTES];
    int column;
};

/* Begin initializes the controller and a blank local frame. */
int crisp_ssd1306_canvas_begin(struct crisp_ssd1306_canvas *,
    const struct crisp_i2c_bus *, int address);
/* Bind a 128-column panel window within SH1106's 132 RAM columns.
 * Use column 2 for the common centered panel. Drawing calls are shared. */
int crisp_sh1106_canvas_begin(struct crisp_ssd1306_canvas *,
    const struct crisp_i2c_bus *, int address, int column);
int crisp_ssd1306_canvas_fill(struct crisp_ssd1306_canvas *, int ink);
/* Update one local pixel. Coordinates outside the visible panel return -1. */
int crisp_ssd1306_canvas_pixel(struct crisp_ssd1306_canvas *, int x, int y, int ink);

/* Draw printable ASCII in 8x8 cells. The origin must be on the display.
 * Glyph pixels outside the right or bottom edge are clipped. Other bytes
 * render as '?'. Ink 0 clears glyph pixels and ink 1 sets them. */
int crisp_ssd1306_canvas_text(struct crisp_ssd1306_canvas *, int x, int y,
    const char *text, int length, int ink);

/* Send the local frame. A failed transfer leaves it available for retry. */
int crisp_ssd1306_canvas_show(const struct crisp_ssd1306_canvas *);

#endif
