/* SPDX-License-Identifier: MIT */
#include "core/primitives.h"
#include "core/error.h"
#include "parts.h"

static Result crc16_part(Value *args, int high_part)
{
    int octets[3];
    for (int i = 0; i < 3; ++i) {
        float n;
        if (!value_to_number(args[i], &n))
            return result_error_arg(ERR_DOESNT_LIKE_INPUT, NULL, value_to_string(args[i]));
        /* Convert all inputs left to right before returning a range error.
         * A later nonnumeric value must still report its Logo type error. */
        octets[i] = n >= 0 && n <= 255 && (float)(int)n == n ? (int)n : -1;
    }
    return result_ok(value_number((float)cl_logo_crc16_part(octets[0], octets[1], octets[2], high_part)));
}

static Result crc16_high(Evaluator *eval, int argc, Value *args)
{
    (void)eval;
    if (argc != 3) return result_error(argc < 3 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    return crc16_part(args, 1);
}

static Result crc16_low(Evaluator *eval, int argc, Value *args)
{
    (void)eval;
    if (argc != 3) return result_error(argc < 3 ? ERR_NOT_ENOUGH_INPUTS : ERR_TOO_MANY_INPUTS);
    return crc16_part(args, 0);
}

void cl_logo_register_crc16(void)
{
    primitive_register("clcrc16hi", 3, crc16_high);
    primitive_register("clcrc16lo", 3, crc16_low);
}
