/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "q8-number.h"

static Result q8_mul(Evaluator *eval, int argc, Value *values)
{
    cl_i16 args[2];
    int i;
    (void)eval;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float n;
        if (!value_to_number(values[i], &n) || !cl_logo_q8_integer(n))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = (cl_i16)n;
    }
    return result_ok(value_number((float)cl_q8_mul_sat(args[0], args[1])));
}

void cl_logo_register_q8(void)
{
    primitive_register("clq8mul", 2, q8_mul);
}
