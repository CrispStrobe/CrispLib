/* SPDX-License-Identifier: MIT */
#include "isqrt-arguments.h"

static int cl_basic_isqrt_value(cb_value value)
{
    cb_real number;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    number = cb_number(value);
    if (!(number >= 0 && number <= 32767) || (cb_real)(long)number != number)
        return -1;
    return cl_basic_isqrt((long)number);
}
