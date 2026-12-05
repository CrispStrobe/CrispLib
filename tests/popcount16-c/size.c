/* SPDX-License-Identifier: MIT */
#include <crisp/popcount16.h>
#include <stdio.h>

int main(void)
{
    int value = 0;
#ifdef WITH_POPCOUNT16
    value = crisp_popcount16(255, 255);
    if (crisp_popcount16(85, 170) != 8 || crisp_popcount16(-1, 0) != -1)
        return 1;
#endif
    putchar('0' + value / 10);
    putchar('0' + value % 10);
    putchar('\n');
    return 0;
}
