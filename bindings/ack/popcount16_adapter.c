/* SPDX-License-Identifier: MIT */
#include <crisp/popcount16.h>
#include "popcount16-abi.h"

int clpopcount16(int high, int low)
{
    return crisp_popcount16(high, low);
}

/* ACK BASIC passes CALL arguments by reference in reverse order. */
void clbpop16(int *count, const int *low, const int *high)
{
    *count = crisp_popcount16(*high, *low);
}
