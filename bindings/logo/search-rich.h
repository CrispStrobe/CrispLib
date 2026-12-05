/* SPDX-License-Identifier: MIT */
#include "search-arguments.h"
#include "search-number.h"

static LgValue cl_logo_search_call(LgRun *run, const LgValue *values, unsigned count)
{
    long a[6], result;
    const char *name = count == 2 ? "clsearchmid" : "clsearchstep";
    for (unsigned i = 0; i < count; ++i)
        a[i] = cl_logo_search_integer(lg_numeric(run, name, values[i]));
    result = cl_logo_search(a, count);
    return result == -32768L ? lg_bool(false) : lg_num((float)result);
}
