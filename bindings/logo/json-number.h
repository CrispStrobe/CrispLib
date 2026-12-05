/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_JSON_NUMBER_H
#define CL_LOGO_JSON_NUMBER_H
#include "bindings/shared/json-stage.h"

static long cl_logo_json_integer(float number)
{
    if (!(number >= 0 && number <= 255) || (float)(long)number != number) return -1;
    return (long)number;
}
#endif
