/* SPDX-License-Identifier: MIT */
#include "bindings/shared/base64_encode-stage.h"

static long cl_basic_base64_encode_integer(cb_value value)
{
    cb_real n;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    n = cb_number(value);
    if (!(n >= -1 && n <= 255) || (cb_real)(long)n != n) return -2;
    return (long)n;
}
