/* SPDX-License-Identifier: MIT */
#ifndef CL_BASIC_HEX_ARGUMENTS_H
#define CL_BASIC_HEX_ARGUMENTS_H
#include <crisp/hex.h>

static int cl_basic_hex_pair(long high, long low)
{
    if (high < 0 || high > 255 || low < 0 || low > 255) return -1;
    return cl_hex_pair((int)high, (int)low);
}
#endif
