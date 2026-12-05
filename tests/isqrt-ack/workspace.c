/* SPDX-License-Identifier: MIT */
#include <crisp/isqrt.h>

int main(void)
{
#ifdef WITH_ISQRT
    if (cl_isqrt(0) != 0 || cl_isqrt(32760) != 180 ||
        cl_isqrt(32767) != 181 || cl_isqrt(-1) != -1)
        return 1;
#endif
    return 0;
}
