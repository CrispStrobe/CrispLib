/* SPDX-License-Identifier: MIT */
#include <crisp/ceildiv.h>

int cl_ceildiv(int numerator, int denominator)
{
    if (numerator < 0 || numerator > 32767 ||
        denominator <= 0 || denominator > 32767)
        return -1;
    if (numerator == 0)
        return 0;
    return 1 + (numerator - 1) / denominator;
}
