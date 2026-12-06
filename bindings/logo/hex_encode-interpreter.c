/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "hex_encode-number.h"

static Result hex_encode_call(int argc, Value *values, int operation)
{
    long args[2];
    int i;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float value;
        if (!value_to_number(values[i], &value))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_hex_encode_integer(value);
    }
    int result = operation ? cl_front_hex_encode_put(args[0], args[1])
                           : cl_front_hex_encode_read(args[0], args[1]);
    return result_ok(value_number((float)result));
}

static Result hex_encode_put(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return hex_encode_call(argc, values, 1);
}

static Result hex_encode_read(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return hex_encode_call(argc, values, 0);
}

void cl_logo_register_hex_encode(void)
{
    cl_front_hex_encode_reset();
    primitive_register("clhexeread", 2, hex_encode_read);
    primitive_register("clhexeput", 2, hex_encode_put);
}
