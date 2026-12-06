/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CRC8_H
#define CRISP_CRC8_H

/* CRC-8/SMBUS. Start with zero, then pass each returned state to the next
 * call. Both arguments must be in 0..255. An invalid argument returns -1. */
int crisp_crc8_update(int state, int octet);

#endif
