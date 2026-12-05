/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_SEARCH_ARGUMENTS_H
#define CL_LOGO_SEARCH_ARGUMENTS_H
#include <crisp/search.h>

static long cl_logo_search(const long *a, unsigned count)
{
    cl_size lo, hi;
    cl_i16 sample, key;
    if (a[0] < 0 || a[1] < a[0] || a[1] > 32767L)
        return count == 2 ? -1 : -32768L;
    lo = (cl_size)a[0];
    hi = (cl_size)a[1];
    if (count == 2) return (long)cl_search_midpoint(lo, hi);
    if (a[2] < -128 || a[2] > 127 || a[3] < 0 || a[3] > 255 ||
        a[4] < -128 || a[4] > 127 || a[5] < 0 || a[5] > 255)
        return -32768L;
    sample = (cl_i16)(a[2] * 256L + a[3]);
    key = (cl_i16)(a[4] * 256L + a[5]);
    if (cl_i16_search_step(&lo, &hi, sample, key) != CL_OK) return -32768L;
    return lo != (cl_size)a[0] ? -(long)lo : (long)hi;
}
#endif
