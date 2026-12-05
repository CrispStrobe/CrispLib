/* SPDX-License-Identifier: MIT */
#include <stddef.h>
#include "search-arguments.h"

/* Native BBCSDL integer SYS dispatch has twelve word slots. Clang-built
 * interpreters add eight FP slots. Small signed BASIC arguments arrive
 * sign-extended; reconstruct them through their defined low 16 bits. */
#ifdef CL_BBCSDL_CLANG_DISPATCH
#define CL_FP_SLOTS , double f0, double f1, double f2, double f3, double f4, double f5, double f6, double f7
#define CL_IGNORE_FP() (void)f0;(void)f1;(void)f2;(void)f3;(void)f4;(void)f5;(void)f6;(void)f7
#else
#define CL_FP_SLOTS
#define CL_IGNORE_FP() ((void)0)
#endif
#define CL_TAIL size_t i4,size_t i5,size_t i6,size_t i7,size_t i8,size_t i9,size_t i10,size_t i11 CL_FP_SLOTS
#define CL_IGNORE_TAIL() (void)i4;(void)i5;(void)i6;(void)i7;(void)i8;(void)i9;(void)i10;(void)i11;CL_IGNORE_FP()

long long cl_basic_sys_search_mid(size_t lo, size_t hi, size_t i2, size_t i3, CL_TAIL)
{
    (void)i2; (void)i3;
    CL_IGNORE_TAIL();
    if (lo > 32767 || hi > 32767) return -1;
    return cl_basic_search_mid((long)lo, (long)hi);
}

static long signed_i16(size_t word)
{
    long bits = (long)(word & 65535U);
    return bits >= 32768L ? bits - 65536L : bits;
}

long long cl_basic_sys_search_step(size_t lo, size_t hi, size_t sample, size_t key, CL_TAIL)
{
    CL_IGNORE_TAIL();
    if (lo > 32767 || hi > 32767) return -32768L;
    return cl_basic_search_step((long)lo, (long)hi, signed_i16(sample), signed_i16(key));
}
