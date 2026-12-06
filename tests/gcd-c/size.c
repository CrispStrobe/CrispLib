/* SPDX-License-Identifier: MIT */
#include <crisp/gcd.h>
#include <stdio.h>

int main(void)
{
    int value = 0;
#ifdef WITH_GCD
    value = crisp_gcd(48, 18);
    if (crisp_gcd(17711, 28657) != 1 || crisp_gcd(-1, 0) != -1)
        return 1;
#endif
    putchar('0' + value / 10);
    putchar('0' + value % 10);
    putchar('\n');
    return 0;
}
