/* SPDX-License-Identifier: MIT */
#ifndef CL_BASIC_PRNG_ARGUMENTS_H
#define CL_BASIC_PRNG_ARGUMENTS_H
#include <crisp/prng.h>

static int cl_basic_prng_next(long state)
{
    if (state < 1 || state > 30268) return 0;
    return cl_prng_next((int)state);
}
#endif
