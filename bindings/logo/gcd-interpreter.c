/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "gcd-number.h"

static Result gcd_reporter(Evaluator *eval, int argc, Value *values)
{
    int args[2];
    int i;
    (void)eval;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float value;
        if (!value_to_number(values[i], &value))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_gcd_arg(value);
    }
    return result_ok(value_number((float)crisp_gcd(args[0], args[1])));
}

void cl_logo_register_gcd(void)
{
    primitive_register("crispgcd", 2, gcd_reporter);
}
