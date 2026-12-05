/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "json-number.h"

static Result json_call(int argc, Value *values, int operation)
{
    long args[2];
    int i;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float value;
        if (!value_to_number(values[i], &value))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_json_integer(value);
    }
    if (operation == 2) return result_ok(value_number((float)cl_front_json_field(args[0], args[1])));
    return result_ok(value_number((float)(operation == 1 ? cl_front_json_put(args[0], args[1]) :
                                               cl_front_json_tokens(args[0], args[1]))));
}

static Result json_put(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return json_call(argc, values, 1);
}

static Result json_tokens(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return json_call(argc, values, 0);
}

static Result json_field(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return json_call(argc, values, 2);
}

void cl_logo_register_json(void)
{
    CL_FRONT_JSON_RESET();
    primitive_register("cljsonfield", 2, json_field);
    primitive_register("cljsonput", 2, json_put);
    primitive_register("cljsontokens", 2, json_tokens);
}
