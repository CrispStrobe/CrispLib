/* SPDX-License-Identifier: MIT */
#include <crisp/calendar.h>
#include <stdio.h>
#include <limits.h>
#include <string.h>

int main(int argc, char **argv)
{
    int year, month, day, expected, inputs;
    if (argc == 2 && strcmp(argv[1], "--dates") == 0) {
        while ((inputs = scanf("%d %d %d %d", &year, &month, &day, &expected)) == 4)
            if (cl_date_valid(year, month, day) != expected)
                return 1;
        return inputs == EOF ? 0 : 1;
    }

    if (argc != 1 || cl_date_valid(INT_MIN, 1, 1) || cl_date_valid(INT_MAX, 1, 1) ||
        cl_date_valid(2000, INT_MIN, 1) || cl_date_valid(2000, INT_MAX, 1) ||
        cl_date_valid(2000, 2, INT_MIN) || cl_date_valid(2000, 2, INT_MAX) ||
        cl_days_in_month(2000, 2, NULL) != CL_INVALID_ARGUMENT ||
        cl_calendar_days(-1, 1) || cl_calendar_days(1, -1))
        return 1;
    while ((inputs = scanf("%d %d %d", &year, &month, &expected)) == 3) {
        cl_u8 days;
        for (day = 0; day <= 32; ++day)
            if (cl_date_valid(year, month, day) != (day >= 1 && day <= expected))
                return 1;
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
