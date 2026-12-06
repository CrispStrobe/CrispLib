/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CALENDAR_H
#define CRISP_CALENDAR_H

#include <crisp/types.h>

/* Proleptic Gregorian civil years 1..9999, months 1..12.
   On invalid input return CL_INVALID_ARGUMENT and preserve any output. */
cl_status cl_days_in_month(cl_u16 year, cl_u16 month, cl_u8 *days);

/* Native-int convenience for scalar foreign calls. Zero signals invalid input. */
int cl_calendar_days(int year, int month);

#define CL_CALENDAR_HAS_DATE_VALID 1

/* Return 1 for a date in civil years 1..9999, or 0 for an invalid triple. */
int cl_date_valid(int year, int month, int day);

#endif
