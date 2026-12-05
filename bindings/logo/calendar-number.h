/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_CALENDAR_NUMBER_H
#define CL_LOGO_CALENDAR_NUMBER_H
#include <crisp/calendar.h>

/* Restrict before narrowing. Zero is outside the domain of both arguments. */
static int cl_logo_calendar_input(float n)
{
    if (n >= 1 && n <= 9999 && (float)(int)n == n)
        return (int)n;
    return 0;
}
#endif
