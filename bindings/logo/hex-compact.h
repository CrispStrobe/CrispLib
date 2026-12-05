/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_HEX_COMPACT_H
#define CL_LOGO_HEX_COMPACT_H
#include <crisp/hex.h>

static int cl_logo_hex_count(long n)
{
    return n >= 0 && n <= 32767 ? (int)n : -1;
}

static int cl_logo_hex_pair(long high, long low)
{
    if (high < 0 || high > 255 || low < 0 || low > 255) return -1;
    return cl_hex_pair((int)high, (int)low);
}
#endif
