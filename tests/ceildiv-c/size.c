/* SPDX-License-Identifier: MIT */
#include <crisp/ceildiv.h>
#include <stdio.h>

int main(void)
{
    int value = 0;
#ifdef WITH_CEILDIV
    value = cl_ceildiv(48, 18);
    if (cl_ceildiv(32767, 2) != 16384 || cl_ceildiv(-1, 0) != -1)
        return 1;
#endif
    putchar('0' + value / 10);
    putchar('0' + value % 10);
    putchar('\n');
    return 0;
}
