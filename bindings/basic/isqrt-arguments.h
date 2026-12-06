/* SPDX-License-Identifier: MIT */
#ifndef CRISP_BASIC_ISQRT_ARGUMENTS_H
#define CRISP_BASIC_ISQRT_ARGUMENTS_H
#include <crisp/isqrt.h>

static int cl_basic_isqrt(long value)
{
    if (value < 0 || value > 32767) return -1;
    return cl_isqrt((int)value);
}
#endif
