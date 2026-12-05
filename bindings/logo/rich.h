/* SPDX-License-Identifier: MIT */
#include "parts.h"

static int cl_logo_octet(float n)
{
    if (!(n >= 0 && n <= 255) || (float)(int)n != n) return -1;
    return (int)n;
}

static LgValue cl_logo_report(LgRun *run, LgValue hi, LgValue lo, LgValue octet, int high_part)
{
    const char *name = high_part ? "clcrc16hi" : "clcrc16lo";
    int h = cl_logo_octet(lg_numeric(run, name, hi));
    int l = cl_logo_octet(lg_numeric(run, name, lo));
    int b = cl_logo_octet(lg_numeric(run, name, octet));
    return lg_num((float)cl_logo_crc16_part(h, l, b, high_part));
}
