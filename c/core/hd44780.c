/* SPDX-License-Identifier: MIT */
#include <crisp/hd44780.h>

#ifdef CRISP_STC89_HD44780
int crisp_stc89_lcd_write(int address, int value);
int crisp_stc89_i2c_wait(int milliseconds);
#define WRITE(lcd, value) crisp_stc89_lcd_write((lcd)->address, value)
#define BUS_READY(lcd) (1)
#else
#define WRITE(lcd, value) crisp_pcf8574_write((lcd)->bus, (lcd)->address, value)
#define BUS_READY(lcd) ((lcd)->bus && (lcd)->bus->write_byte && (lcd)->delay_ms)
#endif

static int valid(const struct crisp_hd44780 *lcd)
{
    int group;
    if (!lcd || !BUS_READY(lcd) || (lcd->backlight != 0 && lcd->backlight != 1))
        return 0;
    group = lcd->address & ~7;
    return group == 0x20 || group == 0x38;
}

static int pulse(const struct crisp_hd44780 *lcd, unsigned char nibble, int data)
{
    int value = nibble * 16 + lcd->backlight * 8 + data;
    int status = WRITE(lcd, value);
    if (status)
        return status;
    status = WRITE(lcd, value + 4);
    if (!status)
        return WRITE(lcd, value);

    /* A transport failure can leave the actual output state uncertain. */
    (void)WRITE(lcd, value);
    return status;
}

static int delay_ms(const struct crisp_hd44780 *lcd, int milliseconds)
{
#ifdef CRISP_STC89_HD44780
    (void)lcd;
    return crisp_stc89_i2c_wait(milliseconds);
#else
    return lcd->delay_ms(lcd->bus->context, milliseconds);
#endif
}

static int send(const struct crisp_hd44780 *lcd, unsigned char octet, int data, int wait_ms)
{
    int status = pulse(lcd, octet >> 4, data);
    if (status)
        return status;
    status = pulse(lcd, octet & 15, data);
    return status ? status : delay_ms(lcd, wait_ms);
}

int crisp_hd44780_init(const struct crisp_hd44780 *lcd)
{
    static const unsigned char nibbles[] = {3, 3, 3, 2};
    static const unsigned char delays[] = {5, 1, 1, 1};
    static const unsigned char commands[] = {0x28, 0x08, 0x01, 0x06, 0x0c};
    int status, i;
    if (!valid(lcd))
        return -1;

    status = delay_ms(lcd, 40);
    /* Park E low while RW is high before issuing the first instruction.
     * The expander powers up with E and RW released high. */
    if (!status)
        status = WRITE(lcd, lcd->backlight * 8 + 2);
    for (i = 0; i < 4 && !status; ++i) {
        status = pulse(lcd, nibbles[i], 0);
        if (!status)
            status = delay_ms(lcd, delays[i]);
    }
    for (i = 0; i < 5 && !status; ++i)
        status = send(lcd, commands[i], 0, commands[i] == 1 ? 2 : 1);
    return status;
}

#ifdef CRISP_STC89_I2C_WORKBENCH
int crisp_hd44780_seek(const struct crisp_hd44780 *lcd, int row, int column)
{
    if (!valid(lcd) || row < 0 || row > 1 || column < 0 || column >= 16)
        return -1;
    return send(lcd, 0x80 + row * 64 + column, 0, 1);
}
#else
int crisp_hd44780_clear(const struct crisp_hd44780 *lcd)
{
    return valid(lcd) ? send(lcd, 0x01, 0, 2) : -1;
}

int crisp_hd44780_seek_geometry(const struct crisp_hd44780 *lcd,
    enum crisp_hd44780_geometry geometry, int row, int column)
{
    static const unsigned char row_address[] = {0, 0x40, 0x14, 0x54};
    int rows, columns;
    if (geometry == CRISP_LCD_16X2) {
        rows = 2;
        columns = 16;
    } else if (geometry == CRISP_LCD_20X4) {
        rows = 4;
        columns = 20;
    } else {
        return -1;
    }
    if (!valid(lcd) || row < 0 || row >= rows || column < 0 || column >= columns)
        return -1;
    return send(lcd, 0x80 + row_address[row] + column, 0, 1);
}

int crisp_hd44780_seek(const struct crisp_hd44780 *lcd, int row, int column)
{
    return crisp_hd44780_seek_geometry(lcd, CRISP_LCD_16X2, row, column);
}

#endif

int crisp_hd44780_put(const struct crisp_hd44780 *lcd, int octet)
{
    if (!valid(lcd) || octet < 0 || octet > 255)
        return -1;
    return send(lcd, octet, 1, 1);
}

#ifndef CRISP_STC89_I2C_WORKBENCH
int crisp_hd44780_backlight(struct crisp_hd44780 *lcd, int enabled)
{
    int status;
    if (!valid(lcd) || (enabled != 0 && enabled != 1))
        return -1;
    status = WRITE(lcd, enabled * 8);
    if (!status)
        lcd->backlight = enabled;
    return status;
}

int crisp_hd44780_text(const struct crisp_hd44780 *lcd, const char *text)
{
    int status;
    if (!valid(lcd) || !text)
        return -1;
    while (*text) {
        status = send(lcd, (unsigned char)*text++, 1, 1);
        if (status)
            return status;
    }
    return 0;
}
#endif
