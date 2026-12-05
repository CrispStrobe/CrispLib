/* SPDX-License-Identifier: MIT */
#ifndef CRISP_POPCOUNT16_H
#define CRISP_POPCOUNT16_H

/* Count the set bits in two octets. Return -1 if either is outside 0..255. */
int crisp_popcount16(int high, int low);

#endif
