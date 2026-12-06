/* SPDX-License-Identifier: MIT */
#include "crc8-arguments.h"

static long cl_basic_crc8_integer(cb_value value)
{
    cb_real number;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    number = cb_number(value);
    if (!(number >= 0 && number <= 255) || (cb_real)(long)number != number) return -1;
    return (long)number;
}
