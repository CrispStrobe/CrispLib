/* SPDX-License-Identifier: MIT */
#include <crisp/isqrt.h>
#include <limits.h>

int main(void)
{
    return !(cl_isqrt(0) == 0 && cl_isqrt(1) == 1 &&
             cl_isqrt(143) == 11 && cl_isqrt(144) == 12 &&
             cl_isqrt(32760) == 180 && cl_isqrt(32761) == 181 &&
             cl_isqrt(32767) == 181 && cl_isqrt(INT_MIN) == -1);
}
