/* SPDX-License-Identifier: MIT */
#include <crisp/bcd_decode.h>

int main(void)
{
#ifdef WITH_BCD_DECODE
    if (crisp_bcd_decode(0) != 0 || crisp_bcd_decode(0x99) != 99 ||
        crisp_bcd_decode(0x1a) != -1 || crisp_bcd_decode(0xa1) != -1 ||
        crisp_bcd_decode(256) != -1)
        return 1;
#endif
    return 0;
}
