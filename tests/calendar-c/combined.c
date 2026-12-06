/* SPDX-License-Identifier: MIT */
#include <crisp/calendar.h>
#include <crisp/prng.h>

int main(void)
{
    cl_u8 days;
    if (cl_days_in_month(2000, 2, &days) != CL_OK)
        return 1;
    if (!cl_date_valid(2000, 2, days) || cl_date_valid(1900, 2, days))
        return 1;
    return cl_prng_next(days) != 4959;
}
