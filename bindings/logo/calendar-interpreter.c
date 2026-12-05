/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "calendar-number.h"

static Result days_in_month(Evaluator *eval, int argc, Value *values)
{
    int args[2];
    int i;
    (void)eval;
    if (argc != 2)
        return result_error(argc < 2 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < 2; ++i) {
        float n;
        if (!value_to_number(values[i], &n))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_calendar_input(n);
    }
    return result_ok(value_number((float)cl_calendar_days(args[0], args[1])));
}

void cl_logo_register_calendar(void)
{
    primitive_register("crispdaysinmonth", 2, days_in_month);
}
