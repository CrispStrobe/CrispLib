54800 REM Gregorian month length, years 1 through 9999. SPDX-License-Identifier: MIT
54810 DEF FNcldaysinmonth(year,month)
54820 LOCAL days%
54830 IF year<1 OR year>9999 OR month<1 OR month>12 THEN =0
54840 IF year<>INT(year) OR month<>INT(month) THEN =0
54850 SYS "cl_basic_sys_days_in_month",INT(year),INT(month) TO days%
54860 =days%
54870 DEF FNcldatevalid(year,month,day)
54880 LOCAL valid%
54890 IF year<1 OR year>9999 OR month<1 OR month>12 OR day<1 OR day>31 THEN =0
54900 IF year<>INT(year) OR month<>INT(month) OR day<>INT(day) THEN =0
54910 SYS "cl_basic_sys_date_valid",INT(year),INT(month),INT(day) TO valid%
54920 =valid%
