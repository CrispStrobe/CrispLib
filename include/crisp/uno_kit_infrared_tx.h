/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_INFRARED_TX_H
#define CRISP_UNO_KIT_INFRARED_TX_H

/* Blocking 16 MHz ATmega328P NEC transmitter on D3 (OC2B). Each call
 * temporarily uses Timer 2 and leaves D3 as an idle-low output. Returns
 * 0 on success, -1 for invalid arguments or -2 for Timer 2 in use. */
int clirnecsend(int low, int high, int command, int extended);
/* Schedule a repeat about 110 ms after the preceding frame's start. */
int clirnecsendrepeat(void);

#endif
