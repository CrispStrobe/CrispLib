/* SPDX-License-Identifier: MIT */
#include <crisp/bcd_decode.h>
#include <stdio.h>

int main(void)
{
    int decoded = 0;
#ifdef WITH_BCD_DECODE
    decoded = crisp_bcd_decode(0x59);
    if (crisp_bcd_decode(0x9a) != -1 || crisp_bcd_decode(0xa9) != -1)
        return 1;
#endif
    putchar('0' + decoded / 10);
    putchar('0' + decoded % 10);
    putchar('\n');
    return 0;
}
