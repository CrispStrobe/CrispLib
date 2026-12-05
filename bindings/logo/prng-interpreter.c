/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "prng-number.h"

static Result prng_next(Evaluator *eval, int argc, Value *values)
{
    float state;
    (void)eval;
    if (argc != 1)
        return result_error(argc < 1 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    if (!value_to_number(values[0], &state))
        return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[0]));
    return result_ok(value_number((float)cl_logo_prng_number(state)));
}

void cl_logo_register_prng(void)
{
    primitive_register("clprngnext", 1, prng_next);
}
