/* SPDX-License-Identifier: MIT */
/* Page-aligned text on STC89 without a framebuffer. */
#include <crisp/circuit.h>
#include "../../core/oled-init.h"
#ifdef CRISP_STC89_ACK_FLASH_FONT
extern int crisp_stc89_font_row(int index);
#else
#include "../../core/ssd1306_font.h"
#endif

#define OLED_WIDTH 128
#define OLED_HEIGHT 64
#define OLED_GLYPH_SIZE 8

static unsigned char oled_address;

/* These are write-only frames, already in the transport's xdata buffer. */
#define oled_packet (crisp_stc89_i2c_frame + 3)

static int oled_send(unsigned char count)
{
    crisp_stc89_i2c_frame[0] = oled_address * 2;
    crisp_stc89_i2c_frame[1] = count;
    crisp_stc89_i2c_frame[2] = 0;
    crisp_stc89_i2c_transfer();
    return crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS] ? (int)crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS] - 256 : 0;
}

static int oled_command(unsigned char command)
{
    oled_packet[0] = 0;
    oled_packet[1] = command;
    return oled_send(2);
}

static int oled_seek(unsigned char page, unsigned char column)
{
    int status;
    column += CRISP_STC89_OLED_COLUMN;
    status = oled_command(0xb0 + page);
    if (!status)
        status = oled_command(column & 15);
    if (!status)
        status = oled_command(0x10 + (column >> 4));
    return status;
}

static int oled_begin(int address)
{
#if CRISP_STC89_OLED_COLUMN == 2
    static const unsigned char commands[] = CRISP_SH1106_INIT_BYTES;
#else
    static const unsigned char commands[] = CRISP_SSD1306_INIT_BYTES;
#endif
    unsigned char index;
    int status = 0;
    oled_address = (unsigned char)address;
    for (index = 0; index < sizeof commands && !status; ++index)
        status = oled_command(commands[index]);
    if (status)
        oled_address = 0;
    return status;
}

static int oled_clear(void)
{
    unsigned char page, pair;
    int status = 0;
    for (page = 0; page < 8 && !status; ++page) {
        status = oled_seek(page, 0);
        oled_packet[0] = 0x40;
        oled_packet[1] = oled_packet[2] = 0;
        for (pair = 0; pair < 64 && !status; ++pair)
            status = oled_send(3);
    }
    return status;
}

static unsigned char oled_glyph_column(unsigned char glyph, unsigned char bit)
{
    unsigned char row, pixels = 0, mask = 1;
    for (row = 0; row < OLED_GLYPH_SIZE; ++row) {
#ifdef CRISP_STC89_ACK_FLASH_FONT
        if (crisp_stc89_font_row((int)glyph * 8 + row) & bit)
#else
        if (glyphs[glyph][row] & bit)
#endif
            pixels |= mask;
        mask <<= 1;
    }
    return pixels;
}

static int oled_glyph(unsigned char x, unsigned char page, unsigned char octet)
{
    unsigned char glyph = (octet >= 32 && octet <= 126 ? octet : '?') - 32;
    unsigned char bit = 1;
    unsigned char remaining = OLED_WIDTH - x;
    int status = oled_seek(page, x);
    if (remaining > OLED_GLYPH_SIZE)
        remaining = OLED_GLYPH_SIZE;
    oled_packet[0] = 0x40;
    while (remaining && !status) {
        unsigned char count = 2;
        oled_packet[1] = oled_glyph_column(glyph, bit);
        bit <<= 1;
        --remaining;
        if (remaining) {
            oled_packet[2] = oled_glyph_column(glyph, bit);
            bit <<= 1;
            --remaining;
            count = 3;
        }
        status = oled_send(count);
    }
    return status;
}

#ifdef CRISP_STC89_OLED_CONSOLE
static unsigned char column, page;
#ifdef CRISP_STC89_ACK_CAPTURE
#include "display-capture.h"
#else
static unsigned char capture;
static int capture_error;

int crisp_stc89_oled_putchar(int character)
{
    if (!capture)
        return 0;
    if (!capture_error && character != '\r' && character != '\n' && column < OLED_WIDTH) {
        capture_error = oled_glyph(column, page, (unsigned char)character);
        column += OLED_GLYPH_SIZE;
    }
    return 1;
}

#endif

static int oled_capture(int enable, int x, int y, int ink)
{
#ifndef CRISP_STC89_ACK_CAPTURE
    if (!enable && !x && !y && !ink) {
        capture = 0;
        return capture_error;
    }
#endif
    if (!oled_address || enable != 1 || x < 0 || x >= OLED_WIDTH ||
        y < 0 || y >= OLED_HEIGHT || (y & 7) || ink != 1)
        return -1;
#ifdef CRISP_STC89_ACK_CAPTURE
    begin_capture();
#else
    capture = 1;
    capture_error = 0;
#endif
    column = (unsigned char)x;
    page = (unsigned char)y >> 3;
    return 0;
}
#endif

#ifdef CRISP_STC89_ACK_CAPTURE
#if CRISP_STC89_OLED_COLUMN == 2
void clbsh1106begin(int *result, const int *offset, const int *address, const int *sda, const int *scl)
#else
void clbssd1306begin(int *result, const int *address, const int *sda, const int *scl)
#endif
{
    (void)end_capture();
#if CRISP_STC89_OLED_COLUMN == 2
    if (*offset != 2) {
        *result = -1;
        return;
    }
#endif
    *result = *scl == SCL && *sda == SDA && (*address == 0x3c || *address == 0x3d) ?
        oled_begin(*address) : -1;
}

void clboledfill(int *result, const int *ink)
{
    *result = oled_address && !*ink ? oled_clear() : -1;
}

void clboledcapture(int *result, const int *ink, const int *y, const int *x)
{
    *result = oled_capture(1, *x, *y, *ink);
}

void clboledrestore(int *result)
{
    unsigned char i, count = end_capture();
    int status = 0;
    for (i = 0; i < count && column < OLED_WIDTH && !status; ++i) {
        status = oled_glyph(column, page, crisp_stc89_display_capture[2 + i]);
        column += OLED_GLYPH_SIZE;
    }
    *result = status;
}
#else

int clcircuit(int service, int a, int b, int c, int d)
{
    if (service == CL_CIRCUIT_OLED_BEGIN) {
        if (a != SCL * 128 + SDA || (b != 0x3c && b != 0x3d) ||
            c != (CRISP_STC89_OLED_COLUMN != 0) || d != CRISP_STC89_OLED_COLUMN)
            return -1;
#ifdef CRISP_STC89_OLED_CONSOLE
#ifdef CRISP_STC89_ACK_CAPTURE
        (void)end_capture();
#else
        capture = 0;
#endif
#endif
        return oled_begin(b);
    }
    if (service == CL_CIRCUIT_OLED_FILL)
        return !oled_address || a || b || c || d ? -1 : oled_clear();
    if (service == CL_CIRCUIT_OLED_GLYPH) {
        if (!oled_address || a < 0 || a >= OLED_WIDTH || b < 0 || b >= OLED_HEIGHT ||
            (b & 7) || c != 1 || d < 0 || d > 255)
            return -1;
        return oled_glyph((unsigned char)a, (unsigned char)b >> 3, (unsigned char)d);
    }
#ifdef CRISP_STC89_OLED_CONSOLE
    if (service == CL_CIRCUIT_OLED_CONSOLE)
        return oled_capture(a, b, c, d);
#endif
    return -1;
}

#endif
