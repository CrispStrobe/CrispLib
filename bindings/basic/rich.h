/* SPDX-License-Identifier: MIT */
#include "arguments.h"

/* Consume the language value before the next argument can raise an error. */
static long cl_basic_argument(cb_value value, long limit)
{
    cb_real n;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    n = cb_number(value);
    if (n >= 0 && n <= limit && (cb_real)(long)n == n) return (long)n;
    return -1;
}
