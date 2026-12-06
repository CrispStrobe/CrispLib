/* SPDX-License-Identifier: MIT */
#include <crisp/crc8.h>
#include <limits.h>
#include <stdio.h>

int main(void)
{
    int i, state = 0;
    /* ASCII bytes of "123456789", independent of the C execution charset. */
    for (i = 49; i <= 57; ++i)
        state = crisp_crc8_update(state, i);
    if (state != 244 || crisp_crc8_update(state, state) != 0)
        return 1;
    if (crisp_crc8_update(INT_MIN, 255) != -1 || crisp_crc8_update(255, INT_MAX) != -1)
        return 1;
    puts("CRC8 OK");
    return 0;
}
