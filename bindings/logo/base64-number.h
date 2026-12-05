/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_BASE64_NUMBER_H
#define CL_LOGO_BASE64_NUMBER_H
#include "bindings/shared/base64-stage.h"

static long cl_logo_base64_integer(float number)
{
    if (!(number >= -1 && number <= 255) || (float)(long)number != number) return -2;
    return (long)number;
}
#endif
