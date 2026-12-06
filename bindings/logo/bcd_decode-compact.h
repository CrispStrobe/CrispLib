/* SPDX-License-Identifier: MIT */
#ifndef CRISP_LOGO_BCD_DECODE_COMPACT_H
#define CRISP_LOGO_BCD_DECODE_COMPACT_H
#include <crisp/bcd_decode.h>

static int cl_logo_bcd_decode_compact(long value)
{
    if (value < 0 || value > 255) return -1;
    return crisp_bcd_decode((int)value);
}
#endif
