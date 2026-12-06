/* SPDX-License-Identifier: MIT */
/* Host-only oracle. C99 signed division truncates toward zero. For a fixed
 * first operand, repeated addition obtains each exact product independently
 * of the implementation's multiply. Test all 2^32 ordered input pairs. */
#include <crisp/q8.h>
#include <stdio.h>

int main(void)
{
    long a, b, exact, value, remainder;
    cl_i16 got;

    for (a = -32768L; a <= 32767L; ++a) {
        exact = -32768L * a;
        for (b = -32768L; b <= 32767L; ++b, exact += a) {
            value = exact / 256;
            remainder = exact % 256;
            if (remainder >= 128)
                ++value;
            if (remainder <= -128)
                --value;
            if (value > 32767)
                value = 32767;
            if (value < -32768L)
                value = -32768L;
            got = cl_q8_mul_sat((cl_i16)a, (cl_i16)b);
            if (got != value) {
                fprintf(stderr, "%ld * %ld: expected %ld, got %d\n",
                        a, b, value, (int)got);
                return 1;
            }
        }
    }
    puts("All 4,294,967,296 ordered Q8.8 input pairs matched");
    return 0;
}
