/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "ini-number.h"

static Result ini_call(int argc, Value *values, int operation)
{
    long args[2];
    int i;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float value;
        if (!value_to_number(values[i], &value))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_ini_integer(value);
    }
    int result = operation ? cl_front_ini_put(args[0], args[1])
                           : cl_front_ini_field(args[0], args[1]);
    return result_ok(value_number((float)result));
}

static Result ini_put(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return ini_call(argc, values, 1);
}

static Result ini_field(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return ini_call(argc, values, 0);
}

void cl_logo_register_ini(void)
{
    cl_front_ini_used = 0;
    primitive_register("clinifield", 2, ini_field);
    primitive_register("cliniput", 2, ini_put);
}
