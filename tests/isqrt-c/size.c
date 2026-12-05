/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include <crisp/isqrt.h>

int main(void)
{
    int value = 0;
#ifdef WITH_ISQRT
    value = cl_isqrt(32767);
    if (cl_isqrt(-1) != -1 || cl_isqrt(32760) != 180)
        return 1;
#endif
    putchar('0' + value / 100);
    putchar('0' + (value / 10) % 10);
    putchar('0' + value % 10);
    putchar('\n');
    return 0;
}
