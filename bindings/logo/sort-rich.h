/* SPDX-License-Identifier: MIT */
#include "sort-arguments.h"
#include "search-number.h"

static LgValue cl_logo_sort_call(LgRun *run, const LgValue *values, unsigned count)
{
    long a[4];
    const char *name = count == 1 ? "clsortindex" : "clsortafter";
    for (unsigned i = 0; i < count; ++i)
        a[i] = cl_logo_search_integer(lg_numeric(run, name, values[i]));
    return lg_num((float)cl_logo_sort_call_numbers(a, count));
}
