/* SPDX-License-Identifier: MIT */
#include "search-arguments.h"

static CValue cl_logo_search_call(const CValue *values, unsigned count)
{
    long a[6], result;
    unsigned i;
    for (i = 0; i < count; ++i) a[i] = c_integer(values[i]);
    result = cl_logo_search(a, count);
    return result == -32768L ? c_word("false") : c_num(result);
}
