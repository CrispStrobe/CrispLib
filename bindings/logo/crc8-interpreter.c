/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "crc8-number.h"

static Result crc8_update(Evaluator *eval, int argc, Value *values)
{
    int args[2];
    int i;
    (void)eval;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float number;
        if (!value_to_number(values[i], &number))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_crc8_byte(number);
    }
    return result_ok(value_number((float)crisp_crc8_update(args[0], args[1])));
}

void cl_logo_register_crc8(void)
{
    primitive_register("crispcrc8", 2, crc8_update);
}
