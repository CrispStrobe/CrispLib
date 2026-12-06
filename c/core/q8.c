/* SPDX-License-Identifier: MIT */
#include <crisp/q8.h>

cl_i16 cl_q8_mul_sat(cl_i16 a, cl_i16 b)
{
    /* Both the product and its magnitude fit the minimum C89 signed long. */
    long product = (long)a * (long)b;
    unsigned long magnitude;
    unsigned long rounded;

    magnitude = (unsigned long)(product < 0 ? -product : product);
    rounded = (magnitude + 128UL) >> 8;
    if (product < 0) {
        if (rounded >= 32768UL)
            return (-32767 - 1);
        return (cl_i16)-(cl_i16)rounded;
    }
    if (rounded > 32767UL)
        return 32767;
    return (cl_i16)rounded;
}
