/* SPDX-License-Identifier: MIT */
#include <crisp/isqrt.h>

int cl_isqrt(int value)
{
    int root = 0;
    int bit;

    if (value < 0 || value > 32767)
        return -1;
    /* Each power of four contributes one bit to the square root. */
    for (bit = 16384; bit != 0; bit >>= 2) {
        if (value >= root + bit) {
            value -= root + bit;
            root = (root >> 1) + bit;
        } else {
            root >>= 1;
        }
    }
    return root;
}
