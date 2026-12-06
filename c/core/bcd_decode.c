/* SPDX-License-Identifier: MIT */
#include <crisp/bcd_decode.h>

int crisp_bcd_decode(int value)
{
    int tens;
    int units;

    if (value < 0 || value > 255)
        return -1;
    tens = value >> 4;
    units = value & 15;
    if (tens > 9 || units > 9)
        return -1;
    return tens * 10 + units;
}
