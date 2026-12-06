/* SPDX-License-Identifier: MIT */
#ifndef CRISP_BASIC_CEILDIV_ARGUMENTS_H
#define CRISP_BASIC_CEILDIV_ARGUMENTS_H
#include <crisp/ceildiv.h>

static int cl_basic_ceildiv(long a, long b)
{
    if (a < 0 || a > 32767 || b < 0 || b > 32767) return -1;
    return cl_ceildiv((int)a, (int)b);
}
#endif
