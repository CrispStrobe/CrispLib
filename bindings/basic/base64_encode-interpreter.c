/* SPDX-License-Identifier: MIT */
#include <stddef.h>
#include "bindings/shared/base64_encode-stage.h"

/* Match the twelve integer argument slots of BBCSDL's native SYS dispatcher
 * in bbccon.c. Clang-built interpreters include eight trailing FP arguments. */
long long cl_basic_sys_base64_encode(size_t operation, size_t first,
    size_t second, size_t i3, size_t i4, size_t i5, size_t i6,
    size_t i7, size_t i8, size_t i9, size_t i10, size_t i11
#ifdef CL_BBCSDL_CLANG_DISPATCH
    , double f0, double f1, double f2, double f3, double f4,
    double f5, double f6, double f7
#endif
)
{
    (void)i3; (void)i4; (void)i5; (void)i6;
    (void)i7; (void)i8; (void)i9; (void)i10; (void)i11;
#ifdef CL_BBCSDL_CLANG_DISPATCH
    (void)f0; (void)f1; (void)f2; (void)f3;
    (void)f4; (void)f5; (void)f6; (void)f7;
#endif
    /* Native wrappers send the integral domain -1..255 as 0..256.
     * The sentinel 257 stands for every unrepresentable argument. */
    long a = first <= 256 ? (long)first - 1 : -2;
    long b = second <= 256 ? (long)second - 1 : -2;
    if (operation == 2) {
        cl_front_base64_encode_reset();
        return 0;
    }
    return operation ? cl_front_base64_encode_put(a, b) : cl_front_base64_encode_read(a, b);
}
