/* SPDX-License-Identifier: MIT */
#ifndef CRISP_LOGO_POPCOUNT16_NUMBER_H
#define CRISP_LOGO_POPCOUNT16_NUMBER_H
#include <crisp/popcount16.h>

/* Range-check before narrowing, including on hosts with 16-bit int. */
static int cl_logo_popcount16_arg(float value)
{
    if (value >= 0 && value <= 255 && value == (int)value)
        return (int)value;
    return -1;
}
#endif
