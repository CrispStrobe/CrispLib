/* SPDX-License-Identifier: MIT */
#ifndef CRISP_SSD1306_CIRCUIT_H
#define CRISP_SSD1306_CIRCUIT_H

/* Convenience API for a Circuit provider with one buffered OLED. */
int crisp_oled_begin(int bus, int address);
int crisp_oled_begin_sh1106(int bus, int address, int column);
int crisp_oled_fill(int ink);
int crisp_oled_text(int x, int y, const char *text, int length, int ink);
int crisp_oled_print(int x, int y, const char *text, int ink);
int crisp_oled_show(void);

#endif
