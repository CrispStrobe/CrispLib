/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "bcd_decode-number.h"

static Result bcd_decode_report(Evaluator *eval, int argc, Value *values)
{
    float n;
    (void)eval;
    if (argc != 1)
        return result_error(argc < 1 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    if (!value_to_number(values[0], &n))
        return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[0]));
    return result_ok(value_number((float)cl_logo_bcd_decode_number(n)));
}

void cl_logo_register_bcd_decode(void)
{
    primitive_register("clbcddecode", 1, bcd_decode_report);
}
