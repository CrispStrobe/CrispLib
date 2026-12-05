/* SPDX-License-Identifier: MIT */
#ifndef CL_BASIC_Q8_ARGUMENTS_H
#define CL_BASIC_Q8_ARGUMENTS_H
#include <crisp/q8.h>

static int cl_basic_q8_mul(long a, long b)
{
    if (a < -32768L || a > 32767 || b < -32768L || b > 32767)
        cb_fail("Q8.8 requires signed 16-bit integers");
    return cl_q8_mul_sat((cl_i16)a, (cl_i16)b);
}
#endif
