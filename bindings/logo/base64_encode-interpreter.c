/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "base64_encode-number.h"

static Result base64_encode_call(int argc, Value *values, int operation)
{
    long args[2];
    int i;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float value;
        if (!value_to_number(values[i], &value))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_base64_encode_integer(value);
    }
    int result = operation ? cl_front_base64_encode_put(args[0], args[1])
                           : cl_front_base64_encode_read(args[0], args[1]);
    return result_ok(value_number((float)result));
}

static Result base64_encode_put(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return base64_encode_call(argc, values, 1);
}

static Result base64_encode_read(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return base64_encode_call(argc, values, 0);
}

void cl_logo_register_base64_encode(void)
{
    cl_front_base64_encode_reset();
    primitive_register("clb64eread", 2, base64_encode_read);
    primitive_register("clb64eput", 2, base64_encode_put);
}
