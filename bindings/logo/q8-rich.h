/* SPDX-License-Identifier: MIT */
#include "q8-number.h"

static int cl_logo_q8_mul(LgRun *run, LgValue left, LgValue right)
{
    float a = lg_numeric(run, "clq8mul", left);
    float b = lg_numeric(run, "clq8mul", right);
    if (!cl_logo_q8_integer(a) || !cl_logo_q8_integer(b))
        lg_fail(run, "clq8mul requires signed 16-bit integers");
    return cl_q8_mul_sat((cl_i16)a, (cl_i16)b);
}
