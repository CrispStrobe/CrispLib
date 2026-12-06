/* SPDX-License-Identifier: MIT */
#include <crisp/crc8.h>
#include "crc8-abi.h"

int clcrc8(int state, int octet)
{
    return crisp_crc8_update(state, octet);
}

/* ACK BASIC CALL passes references in reverse order; result may alias state. */
void clbcrc8(int *result, const int *octet, const int *state)
{
    *result = crisp_crc8_update(*state, *octet);
}
