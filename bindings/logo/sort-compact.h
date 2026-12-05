/* SPDX-License-Identifier: MIT */
#include "sort-arguments.h"

static CValue cl_logo_sort_call(const CValue *values, unsigned count)
{
    long a[4];
    unsigned i;
    for (i = 0; i < count; ++i) a[i] = c_integer(values[i]);
    return c_num(cl_logo_sort_call_numbers(a, count));
}
