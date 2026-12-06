/* SPDX-License-Identifier: MIT */
#include <crisp/crc8.h>
#include <stdio.h>

int main(void)
{
    int state = 0;
#ifdef WITH_CRC8
    state = crisp_crc8_update(state, 1);
#endif
    putchar('0' + state);
    putchar('\n');
    return 0;
}
