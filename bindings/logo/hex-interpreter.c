/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "hex-number.h"

static Result hex_pair(Evaluator *eval, int argc, Value *values)
{
    float digits[2];
    int i;
    (void)eval;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i)
        if (!value_to_number(values[i], &digits[i]))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
    return result_ok(value_number((float)cl_logo_hex_pair(digits[0], digits[1])));
}

static Result hex_count(Evaluator *eval, int argc, Value *values)
{
    float n;
    (void)eval;
    if (argc != 1)
        return result_error(argc < 1 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    if (!value_to_number(values[0], &n))
        return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[0]));
    return result_ok(value_number((float)cl_logo_hex_count(n)));
}

void cl_logo_register_hex(void)
{
    primitive_register("clhexpair", 2, hex_pair);
    primitive_register("clhexcount", 1, hex_count);
}
