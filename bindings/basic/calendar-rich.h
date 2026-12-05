/* SPDX-License-Identifier: MIT */
#include "calendar-arguments.h"

static long cl_basic_calendar_integer(cb_value value)
{
    cb_real number;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    number = cb_number(value);
    if (!(number >= 1 && number <= 9999) || (cb_real)(long)number != number)
        return 0;
    return (long)number;
}
