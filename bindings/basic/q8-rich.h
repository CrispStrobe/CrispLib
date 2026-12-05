/* SPDX-License-Identifier: MIT */
#include "q8-arguments.h"

static long cl_basic_q8_integer(cb_value value)
{
    cb_real n;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    n = cb_number(value);
    if (!(n >= -32768L && n <= 32767) || (cb_real)(long)n != n)
        cb_fail("Q8.8 requires signed 16-bit integers");
    return (long)n;
}
