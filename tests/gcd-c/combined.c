/* SPDX-License-Identifier: MIT */
#include <crisp/gcd.h>
#include <crisp/prng.h>

int main(void)
{
    return crisp_gcd(cl_prng_next(1), 72) != 9;
}
