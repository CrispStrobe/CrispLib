/* SPDX-License-Identifier: MIT */
#ifndef CRISPLIB_BASIC_ARGUMENTS_H
#define CRISPLIB_BASIC_ARGUMENTS_H
#include <crisp/crc16.h>

static long cl_basic_crc16(long state, long octet)
{
    if (state < 0 || state > 65535L || octet < 0 || octet > 255)
        return -1;
    return (long)cl_crc16_byte((cl_u16)state, (cl_u8)octet);
}
#endif
