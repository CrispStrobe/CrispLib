/* SPDX-License-Identifier: MIT */
#include <crisp/crc8.h>

int crisp_crc8_update(int state, int octet)
{
    unsigned int value;
    int i;
    if (state < 0 || state > 255 || octet < 0 || octet > 255)
        return -1;
    value = (unsigned int)(state ^ octet);
    for (i = 0; i < 8; ++i) {
        unsigned int feedback = (value & 128U) ? 7U : 0U;
        value = ((value << 1) & 255U) ^ feedback;
    }
    return (int)value;
}
