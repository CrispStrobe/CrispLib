/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_api.h>
#ifndef CRISP_CIRCUIT_LCD_TEXT_ONLY
#include <crisp/ssd1306_canvas.h>
#endif

#ifndef CRISP_CIRCUIT_OLED_TEXT_ONLY
int cllcd16text(const char *text, int length)
{
    int index, result;
    if (length < 0 || (!text && length))
        return -1;
    for (index = 0; index < length; ++index) {
        result = cllcd16put((unsigned char)text[index]);
        if (result)
            return result;
    }
    return 0;
}

int cllcd20text(const char *text, int length)
{
    return cllcd16text(text, length);
}

#endif

#ifndef CRISP_CIRCUIT_LCD_TEXT_ONLY
int cloledtext(int x, int y, int ink, const char *text, int length)
{
    int index, result;
    if (x < 0 || x >= CRISP_SSD1306_WIDTH || y < 0 || y >= CRISP_SSD1306_HEIGHT || ink < 0 || ink > 1 ||
        length < 0 || (!text && length))
        return -1;
    for (index = 0; index < length && x < CRISP_SSD1306_WIDTH; ++index, x += CRISP_SSD1306_GLYPH_SIZE) {
        result = cloledglyph(x, y, ink, (unsigned char)text[index]);
        if (result)
            return result;
    }
    return 0;
}
#endif
