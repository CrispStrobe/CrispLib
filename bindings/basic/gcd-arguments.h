/* SPDX-License-Identifier: MIT */
#ifndef CRISP_BASIC_GCD_ARGUMENTS_H
#define CRISP_BASIC_GCD_ARGUMENTS_H
#include <crisp/gcd.h>

static int cl_basic_gcd(long a, long b)
{
    if (a < 0 || a > 32767 || b < 0 || b > 32767) return -1;
    return crisp_gcd((int)a, (int)b);
}
#endif
