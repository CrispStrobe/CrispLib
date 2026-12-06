/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_CRC8_NUMBER_H
#define CL_LOGO_CRC8_NUMBER_H

#include <crisp/crc8.h>

/* Check the Logo number before narrowing it to the provider's int. */
static int cl_logo_crc8_byte(float value)
{
    if (value >= 0 && value <= 255 && (float)(int)value == value)
        return (int)value;
    return -1;
}

#endif
