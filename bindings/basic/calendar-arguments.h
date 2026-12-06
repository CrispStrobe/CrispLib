/* SPDX-License-Identifier: MIT */
#ifndef CL_BASIC_CALENDAR_ARGUMENTS_H
#define CL_BASIC_CALENDAR_ARGUMENTS_H
#include <crisp/calendar.h>

static int cl_basic_days_in_month(long year, long month)
{
    if (year < 1 || year > 9999 || month < 1 || month > 12) return 0;
    return cl_calendar_days((int)year, (int)month);
}

static int cl_basic_date_valid(long year, long month, long day)
{
    if (year < 1 || year > 9999 || month < 1 || month > 12 || day < 1 || day > 31)
        return 0;
    return cl_date_valid((int)year, (int)month, (int)day);
}
#endif
