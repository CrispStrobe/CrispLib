/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/ssd1306_canvas.h>
#include <crisp/ssd1306_circuit.h>

int crisp_oled_begin(int bus, int address)
{
    return clcircuit(CL_CIRCUIT_OLED_BEGIN, bus, address, 0, 0);
}

int crisp_oled_begin_sh1106(int bus, int address, int column)
{
    return clcircuit(CL_CIRCUIT_OLED_BEGIN, bus, address, 1, column);
}

int crisp_oled_fill(int ink)
{
    return clcircuit(CL_CIRCUIT_OLED_FILL, ink, 0, 0, 0);
}

int crisp_oled_text(int x, int y, const char *text, int length, int ink)
{
    int status = 0;
    if (!text || length < 0 || x < 0 || x >= CRISP_SSD1306_WIDTH ||
        y < 0 || y >= CRISP_SSD1306_HEIGHT || (ink != 0 && ink != 1))
        return -1;
    while (length-- > 0 && x < CRISP_SSD1306_WIDTH && !status) {
        status = clcircuit(CL_CIRCUIT_OLED_GLYPH, x, y, ink, (unsigned char)*text++);
        x += 8;
    }
    return status;
}

int crisp_oled_print(int x, int y, const char *text, int ink)
{
    int length = 0;
    if (!text)
        return -1;
    while (length < CRISP_SSD1306_WIDTH / 8 && text[length])
        ++length;
    return crisp_oled_text(x, y, text, length, ink);
}

int crisp_oled_show(void)
{
    return clcircuit(CL_CIRCUIT_OLED_SHOW, 0, 0, 0, 0);
}
