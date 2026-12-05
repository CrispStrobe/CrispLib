/* SPDX-License-Identifier: MIT */
#include <crisp/gcd.h>

int crisp_gcd(int a, int b)
{
    int remainder;

    if (a < 0 || b < 0 || a > 32767 || b > 32767)
        return -1;
    while (b != 0) {
        remainder = a % b;
        a = b;
        b = remainder;
    }
    return a;
}
