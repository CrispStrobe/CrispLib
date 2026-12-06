/* SPDX-License-Identifier: MIT */
#include <stddef.h>
#include <crisp/calendar.h>

/* Match the twelve integer argument slots of BBCSDL's native SYS dispatcher
 * in bbccon.c. Clang-built interpreters include eight trailing FP arguments. */
long long cl_basic_sys_days_in_month(size_t year, size_t month,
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
    if (year > 9999 || month > 12) return 0;
    return cl_calendar_days((int)year, (int)month);
}

long long cl_basic_sys_date_valid(size_t year, size_t month,
    size_t day, size_t i3, size_t i4, size_t i5, size_t i6,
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
    if (year > 9999 || month > 12 || day > 31) return 0;
    return cl_date_valid((int)year, (int)month, (int)day);
}
