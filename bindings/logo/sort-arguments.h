/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_SORT_ARGUMENTS_H
#define CL_LOGO_SORT_ARGUMENTS_H
#include <crisp/sort.h>

static long cl_logo_sort_call_numbers(const long *a, unsigned count)
{
    if (count == 1) return a[0] >= 0 && a[0] <= 32767L ? a[0] : -1;
    if (a[0] < -128 || a[0] > 127 || a[1] < 0 || a[1] > 255 ||
        a[2] < -128 || a[2] > 127 || a[3] < 0 || a[3] > 255) return -1;
    return cl_sort_i16_after((int)(a[0] * 256L + a[1]), (int)(a[2] * 256L + a[3]));
}
#endif
