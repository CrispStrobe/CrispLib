10 REM SPDX-License-Identifier: MIT
20 REM Pin arguments 0 and 1 map to STM32 PA0/PA1 or micro:bit V2 P0/P1. Addresses are seven-bit values.
30 REM Read -10.50 C and 50.00 percent RH. The second address has no device.
40 SCL%=0: SDA%=1: ADDRESS%=68
50 CALL clbsht3xsample(SCL%, SDA%, ADDRESS%, RESULT%)
60 IF RESULT% <> 0 THEN 900
70 CALL clbsht3xcentidegrees(RESULT%)
80 IF RESULT% <> -1050 THEN 900
90 CALL clbsht3xhundredthsrh(RESULT%)
100 IF RESULT% <> 5000 THEN 900
110 SCL%=0: SDA%=1: ADDRESS%=69
120 CALL clbsht3xsample(SCL%, SDA%, ADDRESS%, RESULT%)
130 IF RESULT% <> -3 THEN 900
140 CALL clbsht3xhundredthsrh(RESULT%)
150 IF RESULT% <> -1 THEN 900
800 RESULT%=0: CALL clbreport(RESULT%)
810 END
900 RESULT%=1: CALL clbreport(RESULT%)
910 END
990 DATA 0
