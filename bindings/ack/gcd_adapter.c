/* SPDX-License-Identifier: MIT */
#include <crisp/gcd.h>
#include "gcd-abi.h"

int clgcd(int a, int b)
{
    return crisp_gcd(a, b);
}

/* ACK BASIC passes CALL arguments by reference in reverse order. */
void clbgcd(int *result, const int *b, const int *a)
{
    *result = crisp_gcd(*a, *b);
}
