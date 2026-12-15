/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_INFRARED_H
#define CRISP_UNO_KIT_INFRARED_H

/* Flat integer adapter for native Uno R3 firmware with the standard
 * kit Timer 1 time base (16 MHz / 8, normal mode). Receivers wired to
 * D2-D13 are supported. Poll during idle and capture at least every 100 us.
 * Do not block for 32768 us or more, the hardware counter's wrap period. */
int clirnecbegin(int pin);
/* -2 if not started, -1 rejected frame, 0 no event, 1 command, 2 repeat.
 * Zero and negative results preserve the most recent event. */
int clirnecpoll(void);
/* Address is split into two bytes to fit a signed 16-bit consumer. */
int clirnecaddressbyte(int high);
int clirneccommand(void);
int clirnecextended(void);
int clirnecend(void);

#endif
