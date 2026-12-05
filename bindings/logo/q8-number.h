/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_Q8_NUMBER_H
#define CL_LOGO_Q8_NUMBER_H
#include <crisp/q8.h>

static int cl_logo_q8_integer(float n)
{
    return n >= -32768L && n <= 32767 && (float)(long)n == n;
}
#endif
