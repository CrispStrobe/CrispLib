/* SPDX-License-Identifier: MIT */
#ifndef CRISP_LOGO_ISQRT_NUMBER_H
#define CRISP_LOGO_ISQRT_NUMBER_H
#include <crisp/isqrt.h>

static int cl_logo_isqrt_number(float n)
{
    if (!(n >= 0 && n <= 32767) || n != (int)n)
        return -1;
    return cl_isqrt((int)n);
}
#endif
