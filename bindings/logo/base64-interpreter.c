/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "base64-number.h"

static Result base64_call(int argc, Value *values, int operation)
{
    long args[2];
    int i;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float value;
        if (!value_to_number(values[i], &value))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_base64_integer(value);
    }
    int result = operation ? cl_front_base64_put(args[0], args[1])
                           : cl_front_base64_read(args[0], args[1]);
    return result_ok(value_number((float)result));
}

static Result base64_put(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return base64_call(argc, values, 1);
}

static Result base64_read(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return base64_call(argc, values, 0);
}

void cl_logo_register_base64(void)
{
    cl_front_base64_reset();
    primitive_register("clb64read", 2, base64_read);
    primitive_register("clb64put", 2, base64_put);
}
