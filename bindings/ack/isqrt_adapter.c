/* SPDX-License-Identifier: MIT */
#include <crisp/isqrt.h>
#include "isqrt-abi.h"

int clisqrt(int value)
{
    return cl_isqrt(value);
}

/* ACK BASIC passes CALL arguments by reference, last argument first. */
void clbisqrt(int *root, const int *value)
{
    *root = cl_isqrt(*value);
}
