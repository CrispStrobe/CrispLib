/* SPDX-License-Identifier: MIT */
#include <crisp/bcd_decode.h>
#include <limits.h>

int main(void)
{
    if (crisp_bcd_decode(0x00) != 0 || crisp_bcd_decode(0x42) != 42 ||
        crisp_bcd_decode(0x99) != 99)
        return 1;
    if (crisp_bcd_decode(0x1a) != -1 || crisp_bcd_decode(0xa1) != -1 ||
        crisp_bcd_decode(0x100) != -1 || crisp_bcd_decode(INT_MIN) != -1 ||
        crisp_bcd_decode(INT_MAX) != -1)
        return 2;
    return 0;
}
