/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_HEX_NUMBER_H
#define CL_LOGO_HEX_NUMBER_H
#include <crisp/hex.h>

static int cl_logo_hex_count(float n)
{
    if (!(n >= 0 && n <= 32767) || (float)(int)n != n) return -1;
    return (int)n;
}

static int cl_logo_hex_pair(float high, float low)
{
    if (!(high >= 0 && high <= 255 && low >= 0 && low <= 255) ||
        (float)(int)high != high || (float)(int)low != low) return -1;
    return cl_hex_pair((int)high, (int)low);
}
#endif
