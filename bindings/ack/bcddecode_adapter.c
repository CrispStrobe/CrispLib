/* SPDX-License-Identifier: MIT */
#include <crisp/bcd_decode.h>
#include "bcddecode-abi.h"

int clbcddecode(int value)
{
    return crisp_bcd_decode(value);
}

/* ACK BASIC passes CALL arguments by reference, last argument first. */
void clbbcddecode(int *result, const int *value)
{
    *result = crisp_bcd_decode(*value);
}
