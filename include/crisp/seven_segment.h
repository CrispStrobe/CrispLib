/* SPDX-License-Identifier: MIT */
#ifndef CRISP_SEVEN_SEGMENT_H
#define CRISP_SEVEN_SEGMENT_H

/* Segment bits 0..6 are A..G and bit 7 is DP. Set bits mean illuminated,
 * independent of display polarity. Digits are arranged left to right. */
#define CRISP_SEVEN_SEGMENT_DP 0x80

int crisp_seven_segment_glyph(char character);
/* Formats a signed scaled integer. For example (123, 2) displays 1.23.
 * Width is 1..4. Returns -1 on invalid input/overflow, preserving output. */
int crisp_seven_segment_number(unsigned char *output, int width, long value,
                              int decimal_places, int leading_zeroes);
/* Render up to width glyphs, left aligned. A period lights the preceding
 * glyph's decimal point. Unsupported glyphs return -1 without changes. */
int crisp_seven_segment_text(unsigned char *output, int width, const char *text);

#endif
