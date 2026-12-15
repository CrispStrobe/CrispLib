/* SPDX-License-Identifier: MIT */
#include "crisp/seven_segment.h"

int crisp_seven_segment_glyph(char character)
{
    static const unsigned char numerals[] = {0x3f, 0x06, 0x5b, 0x4f, 0x66, 0x6d, 0x7d, 0x07, 0x7f, 0x6f};
    if (character >= '0' && character <= '9') return numerals[character - '0'];
    switch (character) {
    case ' ': return 0;
    case '-': return 0x40;
    case '_': return 0x08;
    case 'A': case 'a': return 0x77;
    case 'B': case 'b': return 0x7c;
    case 'C': case 'c': return 0x39;
    case 'D': case 'd': return 0x5e;
    case 'E': case 'e': return 0x79;
    case 'F': case 'f': return 0x71;
    case 'H': case 'h': return 0x76;
    case 'L': case 'l': return 0x38;
    case 'P': case 'p': return 0x73;
    case 'U': case 'u': return 0x3e;
    default: return -1;
    }
}

int crisp_seven_segment_number(unsigned char *out, int width, long value,
                              int decimals, int leading_zeroes)
{
    unsigned char digits[4] = {0, 0, 0, 0};
    int i, places, negative = value < 0;
    unsigned int magnitude;
    if (value < -9999L || value > 9999L) return -1;
    magnitude = (unsigned int)value;
    if (negative) magnitude = 0u - magnitude;
    if (!out || width < 1 || width > 4 || decimals < 0 || decimals >= width - negative) return -1;
    i = width - 1;
    places = leading_zeroes ? width - negative : decimals + 1;
    do {
        if (i < negative) return -1;
        digits[i--] = (unsigned char)crisp_seven_segment_glyph((char)('0' + magnitude % 10));
        magnitude /= 10;
        --places;
    } while (magnitude || places > 0);
    if (negative) digits[i] = (unsigned char)crisp_seven_segment_glyph('-');
    if (decimals) digits[width - decimals - 1] |= CRISP_SEVEN_SEGMENT_DP;
    for (i = 0; i < width; ++i) out[i] = digits[i];
    return 0;
}

int crisp_seven_segment_text(unsigned char *out, int width, const char *text)
{
    unsigned char digits[4] = {0, 0, 0, 0};
    int i, glyph, length = 0;
    if (!out || !text || width < 1 || width > 4) return -1;
    while (*text) {
        if (*text == '.') {
            if (!length || (digits[length - 1] & CRISP_SEVEN_SEGMENT_DP)) return -1;
            digits[length - 1] |= CRISP_SEVEN_SEGMENT_DP;
        } else {
            glyph = crisp_seven_segment_glyph(*text);
            if (glyph < 0 || length >= width) return -1;
            digits[length++] = (unsigned char)glyph;
        }
        ++text;
    }
    for (i = 0; i < width; ++i) out[i] = digits[i];
    return 0;
}
