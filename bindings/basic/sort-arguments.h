/* SPDX-License-Identifier: MIT */
#ifndef CL_BASIC_SORT_ARGUMENTS_H
#define CL_BASIC_SORT_ARGUMENTS_H
#include <crisp/sort.h>
static long cl_basic_sort_after(long left, long right)
{
    if (left < -32768L || left > 32767L || right < -32768L || right > 32767L)
        return -1;
    return cl_sort_i16_after((int)left, (int)right);
}
#endif
