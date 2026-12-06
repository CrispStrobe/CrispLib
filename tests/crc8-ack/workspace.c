/* SPDX-License-Identifier: MIT */
#include <crisp/crc8.h>
#include <stdio.h>

int main(void)
{
#ifdef WITH_CRC8
    if (crisp_crc8_update(128, 1) != 142 || crisp_crc8_update(256, 0) != -1) {
        putchar('!');
        return 1;
    }
#endif
    return 0;
}
