/* SPDX-License-Identifier: MIT */
#include <crisp/calendar.h>

static int month_length(unsigned int year, unsigned int month)
{
    if (year < 1U || year > 9999U || month < 1U || month > 12U)
        return 0;
    switch (month) {
    case 2:
        return 28 + (year % 4U == 0U &&
                     (year % 100U != 0U || year % 400U == 0U));
    case 4:
    case 6:
    case 9:
    case 11:
        return 30;
    default:
        return 31;
    }
}

cl_status cl_days_in_month(cl_u16 year, cl_u16 month, cl_u8 *days)
{
    int length;
    if (days == NULL)
        return CL_INVALID_ARGUMENT;
    length = month_length(year, month);
    if (length == 0)
        return CL_INVALID_ARGUMENT;
    *days = (cl_u8)length;
    return CL_OK;
}

int cl_calendar_days(int year, int month)
{
    return month_length((unsigned int)year, (unsigned int)month);
}

int cl_date_valid(int year, int month, int day)
{
    return day >= 1 && day <= cl_calendar_days(year, month);
}
