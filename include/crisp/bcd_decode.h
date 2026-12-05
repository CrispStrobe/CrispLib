/* SPDX-License-Identifier: MIT */
#ifndef CRISP_BCD_DECODE_H
#define CRISP_BCD_DECODE_H

/* Decode two decimal nibbles from one packed BCD byte.
 * Return -1 for values outside 0..255 or digits outside 0..9. */
int crisp_bcd_decode(int value);

#endif
