/* SPDX-License-Identifier: MIT */
#include <crisp/isqrt.h>
#include <crisp/prng.h>

int main(void)
{
    return cl_isqrt(cl_prng_next(1)) != 13;
}
