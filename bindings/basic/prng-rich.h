/* SPDX-License-Identifier: MIT */
#include "prng-arguments.h"

static int cl_basic_prng_value(cb_value value)
{
    cb_real state;
    if (value.string) {
        cb_release(value);
        cb_fail("type mismatch: number required");
    }
    state = cb_number(value);
    if (!(state >= 1 && state <= 30268) || (cb_real)(long)state != state) return 0;
    return cl_basic_prng_next((long)state);
}
