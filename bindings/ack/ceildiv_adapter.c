/* SPDX-License-Identifier: MIT */
#include <crisp/ceildiv.h>
#include "ceildiv-abi.h"

int clceildiv(int a, int b)
{
    return cl_ceildiv(a, b);
}

/* ACK BASIC passes CALL arguments by reference in reverse order. */
void clbceildiv(int *result, const int *b, const int *a)
{
    *result = cl_ceildiv(*a, *b);
}
