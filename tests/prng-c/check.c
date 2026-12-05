/* SPDX-License-Identifier: MIT */
#include <crisp/prng.h>
#include <limits.h>

int main(void)
{
    static const int sequence[] = {171, 29241, 5826, 27638, 4134, 10727};
    int a = 1;
    int b = 1;
    int i;

    for (i = 0; i < 6; ++i) {
        a = cl_prng_next(a);
        b = cl_prng_next(b);
        if (a != sequence[i] || b != sequence[i])
            return 1;
    }
    if (cl_prng_next(30268) != 30098 || cl_prng_next(30269) != 0 ||
        cl_prng_next(0) != 0 || cl_prng_next(INT_MIN) != 0 || cl_prng_next(INT_MAX) != 0)
        return 2;
    return 0;
}
