/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/lcd_circuit.h>

#define LCD_DDRAM_SIZE 80

int crisp_lcd_begin(int bus, int address, int geometry, int backlight)
{
    if (bus < 0 || bus > 16383)
        return -1;
    if (geometry == CRISP_LCD_16X2)
        return clcircuit(CL_CIRCUIT_LCD_INIT, bus / 128, bus % 128, address, backlight);
    if (geometry == CRISP_LCD_20X4)
        return clcircuit(CL_CIRCUIT_LCD_BEGIN, bus, address, geometry, backlight);
    return -1;
}

int crisp_lcd_clear(void)
{
    return clcircuit(CL_CIRCUIT_LCD_CLEAR, 0, 0, 0, 0);
}

int crisp_lcd_set_cursor(int column, int row)
{
    return clcircuit(CL_CIRCUIT_LCD_SEEK, row, column, 0, 0);
}

int crisp_lcd_write(const char *text, int length)
{
    int status = 0;
    if (!text || length < 0 || length > LCD_DDRAM_SIZE)
        return -1;
    while (length-- > 0 && !status)
        status = clcircuit(CL_CIRCUIT_LCD_PUT, (unsigned char)*text++, 0, 0, 0);
    return status;
}

int crisp_lcd_print(const char *text)
{
    int length = 0;
    if (!text)
        return -1;
    while (length < LCD_DDRAM_SIZE && text[length])
        ++length;
    return text[length] ? -1 : crisp_lcd_write(text, length);
}
