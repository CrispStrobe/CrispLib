/* SPDX-License-Identifier: MIT */
#include <crisp/calendar.h>
#include <stdio.h>

int main(void)
{
    int year, month, expected, inputs;
    cl_u8 days;
    if (cl_days_in_month(2000, 2, NULL) != CL_INVALID_ARGUMENT ||
        cl_calendar_days(-1, 1) || cl_calendar_days(1, -1))
        return 1;
    while ((inputs = scanf("%d %d %d", &year, &month, &expected)) == 3) {
        if (cl_calendar_days(year, month) != expected)
            return 1;
        if (year >= 0 && year <= 65535L && month >= 0 && month <= 65535L) {
            days = 123;
            if (cl_days_in_month((cl_u16)year, (cl_u16)month, &days) !=
                (expected ? CL_OK : CL_INVALID_ARGUMENT) ||
                days != (expected ? expected : 123))
                return 1;
        }
    }
    return inputs == EOF ? 0 : 1;
}
