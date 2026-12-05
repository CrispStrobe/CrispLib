/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "sort-arguments.h"
#include "search-number.h"

static Result sort(Value *values, int actual, int expected)
{
    long a[4];
    if (actual != expected)
        return result_error(actual < expected ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (int i = 0; i < expected; ++i) {
        float n;
        if (!value_to_number(values[i], &n))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        a[i] = cl_logo_search_integer(n);
    }
    return result_ok(value_number((float)cl_logo_sort_call_numbers(a, (unsigned)expected)));
}

static Result sort_index(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return sort(values, argc, 2);
}

static Result sort_after(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return sort(values, argc, 6);
}

void cl_logo_register_sort(void)
{
    primitive_register("clsortindex", 1, sort_index);
    primitive_register("clsortafter", 4, sort_after);
}
