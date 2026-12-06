# Gregorian month length and date validation

The MIT-licensed `crisp.calendar` micro module provides month length and date validation for civil years 1 through 9999. Calendar 1.1 adds `cl_date_valid(year, month, day)`. It returns the integer 1 when the year is in range, the month is 1 through 12, and the day falls within that month. Every other integer triple returns 0. It applies the Gregorian leap-year rule throughout that range. February 1900 and 2100 have 28 days, February 2000 and 2400 have 29, and October 1582 has 31. Under this proleptic rule 10 October 1582 is valid, and year zero is invalid. The calculation uses integers, takes constant time, allocates no heap and requires no clock, locale or time zone.

| Consumer | Month length | Date validity | Provider and selection |
| --- | --- | --- | --- |
| C | `cl_days_in_month(2000, 2, &days)` | `cl_date_valid(2000, 2, 29)` | Include `<crisp/calendar.h>` and compile or link `c/core/calendar.c`. `days` is a `cl_u8`. |
| Pascal | `clmonthdays(2000, 2)` | `cldatevalid(2000, 2, 29)` | Include `pascal/core/calendar.p.inc` for standalone P0. For ACK with C, include `bindings/ack/calendar-external.p.inc` and link `calendar_adapter.c` plus the core. |
| ACK Modula-2 | `CrispCalendar.clmonthdays(2000, 2)` | `CrispCalendar.cldatevalid(2000, 2, 29)` | Import `CrispCalendar` and link the ACK adapter and C core. |
| ACK BASIC | `CALL clbmonthdays(Y%,M%,D%)` | `CALL clbdatevalid(Y%,M%,D%,V%)` | Set `Y%=2000`, `M%=2`. The month call writes 29 to `D%`. The date call reads that day and writes 1 to `V%`. |
| Cowgol | `ClDaysInMonth(2000, 2)` | `ClDateValid(2000, 2, 29)` | Include `calendar.coh` from the matching `cgen`, `em22` or `em44` binding directory. |
| CrispBASIC | `FNcldaysinmonth(2000,2)` | `FNcldatevalid(2000,2,29)` | Pass `--allow-crisplib-calendar` to the compiler. Link the generated application with the C core. The restricted browser interpreter uses a calendar-enabled build. |
| CrispLogo | `print crispdaysinmonth 2000 2` | `print crispdatevalid 2000 2 29` | Set the CMake option `CRISPLIB_CALENDAR_ROOT` to the SDK for the interpreter and compiler. Use `--with-crisplib-calendar` for the browser package. |
| Brickwright JavaScript | `crispLib.daysInMonth(2000, 2)` | `crispLib.dateValid(2000, 2, 29)` | Available in the installed JavaScript Code-tab worker. |
| Brickwright Python | `days_in_month(2000, 2)` | `date_valid(2000, 2, 29)` | Import `days_in_month` and `date_valid` from `crisplib`. Python and JavaScript share one Wasm instance per worker. |

On success, the checked C function returns `CL_OK` and writes one byte. A year or month outside the contract, or a null output pointer, returns `CL_INVALID_ARGUMENT`. A non-null output retains its previous value on failure. C callers with signed native integers can use `cl_calendar_days(year, month)` directly. It returns 28 through 31 on success and zero on domain errors. At a wider boundary, check the original values before casting to either C interface.

The scalar language bindings likewise return zero for out-of-range integers. Type and syntax diagnostics follow the frontend. The JavaScript and Python workers raise `TypeError` on a fractional number, boolean or string. Rich BASIC and Logo return zero for fractional numeric dates. Their compact integer-only profiles enforce their existing source-language constraints. BBCSDL's native interpreter uses the small SYS binding and BASIC function definition in `bindings/basic`. The packaged browser interpreter resolves the opted-in function directly.

The C header defines `CL_CALENDAR_HAS_DATE_VALID` so a frontend supporting multiple SDK revisions can detect the new entry point at build time.

The [date validation report](../reports/2026-12-05/date-validation.md) links the installed frontends, shared date cases, target costs and replay results. The [month length report](../reports/2026-12-05/calendar.md) records the consumer revisions, host and retro measurements, standalone Pascal results and replay commands.
