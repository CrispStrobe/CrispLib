/* SPDX-License-Identifier: MIT */
#include "search-arguments.h"

static long cl_basic_search_integer(cb_value value)
{
    cb_real n;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    n = cb_number(value);
    if (!(n >= -32768L && n <= 32767L) || (cb_real)(long)n != n) return -32769L;
    return (long)n;
}
