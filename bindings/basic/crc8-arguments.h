/* SPDX-License-Identifier: MIT */
#ifndef CL_BASIC_CRC8_ARGUMENTS_H
#define CL_BASIC_CRC8_ARGUMENTS_H
#include <crisp/crc8.h>

static int cl_basic_crc8(long state, long octet)
{
    if (state < 0 || state > 255 || octet < 0 || octet > 255) return -1;
    return crisp_crc8_update((int)state, (int)octet);
}
#endif
