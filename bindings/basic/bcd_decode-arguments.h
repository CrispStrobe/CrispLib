/* SPDX-License-Identifier: MIT */
#ifndef CRISP_BASIC_BCD_DECODE_ARGUMENTS_H
#define CRISP_BASIC_BCD_DECODE_ARGUMENTS_H
#include <crisp/bcd_decode.h>

static int cl_basic_bcd_decode(long value)
{
    if (value < 0 || value > 255) return -1;
    return crisp_bcd_decode((int)value);
}
#endif
