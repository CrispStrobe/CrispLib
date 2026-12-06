/* SPDX-License-Identifier: MIT */
#ifndef CRISP_LOGO_CEILDIV_NUMBER_H
#define CRISP_LOGO_CEILDIV_NUMBER_H
#include <crisp/ceildiv.h>

/* Range-check before narrowing, including on hosts with 16-bit int. */
static int cl_logo_ceildiv_arg(float value)
{
    if (value >= 0 && value <= 32767 && value == (int)value)
        return (int)value;
    return -1;
}
#endif
