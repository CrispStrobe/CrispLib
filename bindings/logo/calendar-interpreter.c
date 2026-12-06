/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "calendar-number.h"

static Result calendar(int argc, Value *values, int arity)
{
    int args[3];
    int i;
    if (argc != arity)
        return result_error(argc < arity ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    for (i = 0; i < arity; ++i) {
        float n;
        if (!value_to_number(values[i], &n))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(values[i]));
        args[i] = cl_logo_calendar_input(n);
    }
    if (arity == 2)
        return result_ok(value_number((float)cl_calendar_days(args[0], args[1])));
    return result_ok(value_number((float)cl_date_valid(args[0], args[1], args[2])));
}

static Result days_in_month(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return calendar(argc, values, 2);
}

static Result date_valid(Evaluator *eval, int argc, Value *values)
{
    (void)eval;
    return calendar(argc, values, 3);
}

void cl_logo_register_calendar(void)
{
    primitive_register("crispdaysinmonth", 2, days_in_month);
    primitive_register("crispdatevalid", 3, date_valid);
}
