/* SPDX-License-Identifier: MIT */
#ifndef CRISP_ACK_SEARCH_RANGE_H
#define CRISP_ACK_SEARCH_RANGE_H

#include <limits.h>

/* ACK INTEGER and C int have the same width on the qualified targets.
 * Wide frontends can supply values outside the signed 16-bit domain. */
static int valid_i16(int value)
{
#if INT_MAX > 32767
    return value >= (-32767 - 1) && value <= 32767;
#else
    (void)value;
    return 1;
#endif
}

#endif
