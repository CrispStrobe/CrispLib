/* SPDX-License-Identifier: MIT */
#include <crisp/q8.h>
#include <stdio.h>

int main(void)
{
    if (cl_q8_mul_sat(384, -512) != -768 ||
        cl_q8_mul_sat(1, 128) != 1 ||
        cl_q8_mul_sat(-1, 128) != -1 ||
        cl_q8_mul_sat(32767, 257) != 32767 ||
        cl_q8_mul_sat((-32767 - 1), 257) != (-32767 - 1) ||
        cl_q8_mul_sat((-32767 - 1), -256) != 32767)
        return 1;
    puts("C Q8 OK");
    return 0;
}
