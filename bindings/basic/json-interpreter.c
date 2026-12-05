/* SPDX-License-Identifier: MIT */
#include <stddef.h>
#include "bindings/shared/json-stage.h"

/* Match the twelve integer argument slots of BBCSDL's native SYS dispatcher
 * in bbccon.c. Clang-built interpreters include eight trailing FP arguments. */
long long cl_basic_sys_json(size_t operation, size_t first,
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
    long a = first <= 255 ? (long)first : -1;
    long b = second <= 255 ? (long)second : -1;
    if (operation == 3) {
        CL_FRONT_JSON_RESET();
        return 0;
    }
    if (operation == 2) return cl_front_json_field(a, b);
    return operation == 1 ? cl_front_json_put(a, b) : cl_front_json_tokens(a, b);
}
