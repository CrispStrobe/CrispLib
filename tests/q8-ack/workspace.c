/* SPDX-License-Identifier: MIT */
#include <crisp/q8.h>
#include <stdio.h>

int main(void)
{
#ifdef WITH_Q8
    if (cl_q8_mul_sat(13, 128) != 7 || cl_q8_mul_sat(-13, 128) != -7 ||
        cl_q8_mul_sat((-32767 - 1), (-32767 - 1)) != 32767 ||
        cl_q8_mul_sat(32767, (-32767 - 1)) != (-32767 - 1)) {
        putchar('!');
        return 1;
    }
#endif
    return 0;
}
