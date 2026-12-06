/* SPDX-License-Identifier: MIT */
#include <crisp/calendar.h>
#include "calendar-abi.h"

int clmonthdays(int year, int month)
{
    return cl_calendar_days(year, month);
}

/* ACK BASIC passes CALL arguments by reference in reverse order. */
void clbmonthdays(int *result, const int *month, const int *year)
{
    *result = cl_calendar_days(*year, *month);
}

int cldatevalid(int year, int month, int day)
{
    return cl_date_valid(year, month, day);
}

void clbdatevalid(int *result, const int *day, const int *month, const int *year)
{
    *result = cl_date_valid(*year, *month, *day);
}
