/* SPDX-License-Identifier: MIT */
#include "parts.h"

static CValue cl_logo_report(CValue hi, CValue lo, CValue octet, int high_part)
{
    int h = (int)c_integer(hi);
    int l = (int)c_integer(lo);
    int b = (int)c_integer(octet);
    return c_num(cl_logo_crc16_part(h, l, b, high_part));
}
