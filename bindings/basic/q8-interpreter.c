/* SPDX-License-Identifier: MIT */
#include <stddef.h>
#include <crisp/q8.h>

/* Match the twelve integer argument slots of BBCSDL's native SYS dispatcher
 * in bbccon.c. Clang-built interpreters include eight trailing FP arguments. */
long long cl_basic_sys_q8_mul(size_t a, size_t b,
    size_t i2, size_t i3, size_t i4, size_t i5, size_t i6,
    size_t i7, size_t i8, size_t i9, size_t i10, size_t i11
#ifdef CL_BBCSDL_CLANG_DISPATCH
    , double f0, double f1, double f2, double f3, double f4,
    double f5, double f6, double f7
#endif
)
{
    (void)i2; (void)i3; (void)i4; (void)i5; (void)i6;
    (void)i7; (void)i8; (void)i9; (void)i10; (void)i11;
#ifdef CL_BBCSDL_CLANG_DISPATCH
    (void)f0; (void)f1; (void)f2; (void)f3;
    (void)f4; (void)f5; (void)f6; (void)f7;
#endif
    /* BASIC offsets signed values so native SYS slots are unambiguous. */
    if (a > 65535U || b > 65535U) return 0;
    return cl_q8_mul_sat((cl_i16)((long)a - 32768L), (cl_i16)((long)b - 32768L));
}
