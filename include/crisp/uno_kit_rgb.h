/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_RGB_H
#define CRISP_UNO_KIT_RGB_H

/* Native Uno/Nano PWM on D6 (red), D5 (green), and D3 (blue).
 * Begin owns Timer0 and Timer2, clears the LED, and sets brightness to 255.
 * All calls return zero on success or -1 on invalid input or missing begin. */
int clrgbbegin(int common_anode);
int clrgbwrite(int red, int green, int blue);
int clrgbbrightness(int level);
int clrgbclear(void);

#endif
