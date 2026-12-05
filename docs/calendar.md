# Gregorian month length

The MIT-licensed `crisp.calendar` micro module returns the number of days in a month for civil years 1 through 9999 and months 1 through 12. It applies the Gregorian leap-year rule throughout that range. February 1900 and 2100 have 28 days, February 2000 and 2400 have 29, and October 1582 has 31. There is no regional calendar transition or year zero in this contract. The calculation uses integers, takes constant time, allocates no heap and requires no clock, locale or time zone.

| Consumer | Call for February 2000 | Provider and selection |
| --- | --- | --- |
| C | `cl_days_in_month(2000, 2, &days)` | Include `<crisp/calendar.h>` and compile or link `c/core/calendar.c`. `days` is a `cl_u8`. |
| Pascal | `clmonthdays(2000, 2)` | Include `pascal/core/calendar.p.inc` for standalone P0. For ACK with C, include `bindings/ack/calendar-external.p.inc` and link `calendar_adapter.c` plus the core. |
| ACK Modula-2 | `CrispCalendar.clmonthdays(2000, 2)` | Import `CrispCalendar` and link the ACK adapter and C core. |
| ACK BASIC | `CALL clbmonthdays(Y%,M%,D%)` | Set `Y%=2000`, `M%=2`. The adapter writes 29 to `D%`. |
| Cowgol | `ClDaysInMonth(2000, 2)` | Include `calendar.coh` from the matching `cgen`, `em22` or `em44` binding directory. |
| CrispBASIC | `FNcldaysinmonth(2000,2)` | Pass `--allow-crisplib-calendar` to the compiler. Link the generated application with the C core. The restricted browser interpreter uses a calendar-enabled build. |
| CrispLogo | `print crispdaysinmonth 2000 2` | Set the CMake option `CRISPLIB_CALENDAR_ROOT` to the SDK for the interpreter and compiler. Use `--with-crisplib-calendar` for the browser package. |
| Brickwright JavaScript | `crispLib.daysInMonth(2000, 2)` | Available in the installed JavaScript Code-tab worker. |
| Brickwright Python | `from crisplib import days_in_month`, then `days_in_month(2000, 2)` | The installed Skulpt worker calls the same freestanding Wasm export as JavaScript. |

On success, the checked C function returns `CL_OK` and writes one byte. A year or month outside the contract, or a null output pointer, returns `CL_INVALID_ARGUMENT`. A non-null output retains its previous value on failure. C callers with signed native integers can use `cl_calendar_days(year, month)` directly. It returns 28 through 31 on success and zero on domain errors. At a wider boundary, check the original values before casting to either C interface.

The scalar language bindings likewise return zero for out-of-range integers. Type and syntax diagnostics follow the frontend. The JavaScript and Python workers raise `TypeError` on a fractional number, boolean or string. Rich BASIC and Logo return zero for fractional numeric dates. Their compact integer-only profiles enforce their existing source-language constraints. BBCSDL's native interpreter uses the small SYS binding and BASIC function definition in `bindings/basic`. The packaged browser interpreter resolves the opted-in function directly.

The [execution report](../reports/2026-12-05/calendar.md) records the consumer revisions, host and retro measurements, standalone Pascal results and replay commands.
