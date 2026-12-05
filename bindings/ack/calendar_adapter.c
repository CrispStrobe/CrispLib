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
