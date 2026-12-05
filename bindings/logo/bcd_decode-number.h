/* SPDX-License-Identifier: MIT */
#ifndef CRISP_LOGO_BCD_DECODE_NUMBER_H
#define CRISP_LOGO_BCD_DECODE_NUMBER_H
#include <crisp/bcd_decode.h>

static int cl_logo_bcd_decode_number(float n)
{
    if (!(n >= 0 && n <= 255) || n != (int)n)
        return -1;
    return crisp_bcd_decode((int)n);
}
#endif
