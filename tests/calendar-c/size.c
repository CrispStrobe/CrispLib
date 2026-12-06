/* SPDX-License-Identifier: MIT */
#include <crisp/calendar.h>
#include <stdio.h>

int main(void)
{
    cl_u8 days = 0;
#ifdef WITH_CALENDAR
    if (cl_days_in_month(1900, 2, &days) != CL_OK || days != 28 ||
        cl_days_in_month(2000, 2, &days) != CL_OK ||
        cl_calendar_days(2100, 2) != 28 ||
        !cl_date_valid(2000, 2, days) || cl_date_valid(2100, 2, days))
        return 1;
#endif
    putchar('0' + days / 10);
    putchar('0' + days % 10);
    putchar('\n');
    return 0;
}
