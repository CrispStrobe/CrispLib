/* SPDX-License-Identifier: MIT */
#include <crisp/q8.h>
#include "q8-abi.h"

int clq8mul(int a, int b)
{
#if INT_MAX > 32767
    if (a < (-32767 - 1) || a > 32767 || b < (-32767 - 1) || b > 32767)
        return 0;
#endif
    return cl_q8_mul_sat((cl_i16)a, (cl_i16)b);
}

/* ACK BASIC supplies CALL arguments by reference in reverse order. */
void clbq8(int *result, const int *b, const int *a)
{
    *result = clq8mul(*a, *b);
}
