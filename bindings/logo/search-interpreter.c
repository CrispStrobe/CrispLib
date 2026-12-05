/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "search-arguments.h"
#include "search-number.h"

static Result search(Value *values, int actual, int expected)
{
    long a[6], result;
    if (actual != expected)
        return result_error(actual < expected ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (int i = 0; i < expected; ++i) {
        float n;
        if (!value_to_number(values[i], &n))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        a[i] = cl_logo_search_integer(n);
    }
    result = cl_logo_search(a, (unsigned)expected);
    return result_ok(result == -32768L ? value_bool(false) : value_number((float)result));
}

static Result search_mid(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return search(values, argc, 2);
}

static Result search_step(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return search(values, argc, 6);
}

void cl_logo_register_search(void)
{
    primitive_register("clsearchmid", 2, search_mid);
    primitive_register("clsearchstep", 6, search_step);
}
