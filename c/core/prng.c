/* SPDX-License-Identifier: MIT */
#include <crisp/prng.h>

int cl_prng_next(int state)
{
    int next;

    if (state <= 0 || state >= 30269)
        return 0;
    /* 30269 = 171 * 177 + 2. Both products fit a signed 16-bit int. */
    next = 171 * (state % 177) - 2 * (state / 177);
    if (next < 0)
        next += 30269;
    return next;
}
