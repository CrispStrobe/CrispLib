/* SPDX-License-Identifier: MIT */
#include <crisp/q8.h>
#include <stdio.h>

int main(void)
{
    int answer = 0;
#ifdef WITH_Q8
    answer = cl_q8_mul_sat(13, 128);
#endif
    putchar('0' + answer);
    putchar('\n');
    return 0;
}
