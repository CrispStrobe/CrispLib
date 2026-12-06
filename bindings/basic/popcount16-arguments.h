/* SPDX-License-Identifier: MIT */
#ifndef CRISP_BASIC_POPCOUNT16_ARGUMENTS_H
#define CRISP_BASIC_POPCOUNT16_ARGUMENTS_H
#include <crisp/popcount16.h>

static int cl_basic_popcount16(long high, long low)
{
    if (high < 0 || high > 255 || low < 0 || low > 255) return -1;
    return crisp_popcount16((int)high, (int)low);
}
#endif
