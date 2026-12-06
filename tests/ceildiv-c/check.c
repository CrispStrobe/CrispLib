/* SPDX-License-Identifier: MIT */
#include <crisp/ceildiv.h>
#include <limits.h>
#include <stdio.h>

int main(void)
{
    long n, d;
    int blocks = cl_ceildiv(32767, 128);
    if (blocks != 256 || cl_ceildiv(blocks, 16) != 16 ||
        cl_ceildiv(INT_MIN, 1) != -1 || cl_ceildiv(0, 0) != -1)
        return 1;
#if INT_MAX > 32767
    if (cl_ceildiv(INT_MAX, 1) != -1 || cl_ceildiv(0, INT_MAX) != -1)
        return 1;
#endif
    /* A least covering block count q satisfies (q-1)*d < n <= q*d
     * for positive n. Long products fit in C89's minimum 32-bit long. */
    for (d = 1; d <= 32767; ++d) {
        for (n = 0; n <= 32767; ++n) {
            int q = cl_ceildiv((int)n, (int)d);
            if (q < 0 || q > 32767 || q * d < n ||
                (q > 0 && (q - 1) * d >= n))
                return 1;
        }
    }
    puts("CEILDIV OK: all 1073709056 valid operand pairs");
    return 0;
}
