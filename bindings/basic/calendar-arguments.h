/* SPDX-License-Identifier: MIT */
#ifndef CL_BASIC_CALENDAR_ARGUMENTS_H
#define CL_BASIC_CALENDAR_ARGUMENTS_H
#include <crisp/calendar.h>

static int cl_basic_days_in_month(long year, long month)
{
    if (year < 1 || year > 9999 || month < 1 || month > 12) return 0;
    return cl_calendar_days((int)year, (int)month);
}
#endif
