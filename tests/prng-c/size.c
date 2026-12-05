/* SPDX-License-Identifier: MIT */
#include <crisp/prng.h>
#include <stdio.h>

int main(void)
{
    static const char digits[] = "0123456789abcdef";
    int state = 1;

#ifdef WITH_PRNG
    state = cl_prng_next(cl_prng_next(state));
#endif
    putchar(digits[state >> 12]);
    putchar(digits[(state >> 8) & 15]);
    putchar(digits[(state >> 4) & 15]);
    putchar(digits[state & 15]);
    putchar('\n');
    return 0;
}
