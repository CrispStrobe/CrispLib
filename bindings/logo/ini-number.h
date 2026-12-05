/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_INI_NUMBER_H
#define CL_LOGO_INI_NUMBER_H
#include "bindings/shared/ini-stage.h"

static long cl_logo_ini_integer(float number)
{
    if (!(number >= -1 && number <= 255) || (float)(long)number != number) return -2;
    return (long)number;
}
#endif
