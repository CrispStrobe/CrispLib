54800 REM Gregorian month length, years 1 through 9999. SPDX-License-Identifier: MIT
54810 DEF FNcldaysinmonth(year,month)
54820 LOCAL days%
54830 IF year<1 OR year>9999 OR month<1 OR month>12 THEN =0
54840 IF year<>INT(year) OR month<>INT(month) THEN =0
54850 SYS "cl_basic_sys_days_in_month",INT(year),INT(month) TO days%
54860 =days%
