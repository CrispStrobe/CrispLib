/* SPDX-License-Identifier: MIT */
#ifndef CL_BASIC_SEARCH_ARGUMENTS_H
#define CL_BASIC_SEARCH_ARGUMENTS_H
#include <crisp/search.h>

static long cl_basic_search_mid(long lower, long upper)
{
    if (lower < 0 || upper < lower || upper > 32767L) return -1;
    return (long)cl_search_midpoint((cl_size)lower, (cl_size)upper);
}

static long cl_basic_search_step(long lower, long upper, long sample, long key)
{
    cl_size lo, hi;
    if (lower < 0 || upper > 32767L || upper <= lower ||
        sample < -32768L || sample > 32767L || key < -32768L || key > 32767L)
        return -32768L;
    lo = (cl_size)lower;
    hi = (cl_size)upper;
    if (cl_i16_search_step(&lo, &hi, (cl_i16)sample, (cl_i16)key) != CL_OK)
        return -32768L;
    return lo != (cl_size)lower ? -(long)lo : (long)hi;
}
#endif
