/* SPDX-License-Identifier: MIT */
#include "arguments.h"

/* Consume the language value before the next argument can raise an error. */
static long cl_basic_argument(cb_value value, long limit)
{
    long result = -1;
    if (!value.string) {
        cb_real n = cb_number(value);
        if (n >= 0 && n <= limit && (cb_real)(long)n == n)
            result = (long)n;
    }
    cb_release(value);
    return result;
}
