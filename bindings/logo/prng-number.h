/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_PRNG_NUMBER_H
#define CL_LOGO_PRNG_NUMBER_H
#include <crisp/prng.h>

static int cl_logo_prng_number(float state)
{
    if (!(state >= 1 && state <= 30268) || (float)(int)state != state) return 0;
    return cl_prng_next((int)state);
}
#endif
