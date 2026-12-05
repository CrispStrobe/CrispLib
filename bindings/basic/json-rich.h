/* SPDX-License-Identifier: MIT */
#include "bindings/shared/json-stage.h"

static long cl_basic_json_integer(cb_value value)
{
    cb_real n;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    n = cb_number(value);
    if (!(n >= 0 && n <= 255) || (cb_real)(long)n != n) return -1;
    return (long)n;
}
