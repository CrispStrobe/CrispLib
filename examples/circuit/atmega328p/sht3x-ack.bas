10 REM SPDX-License-Identifier: MIT
20 REM Uno and Nano use A5 (19) for SCL and A4 (18) for SDA. Addresses are seven-bit values.
30 REM Read -10.50 C and 50.00 percent RH. The second address has no device.
40 SCL%=19: SDA%=18: ADDRESS%=68
50 CALL clbsht3xsample(SCL%, SDA%, ADDRESS%, RESULT%)
60 IF RESULT% <> 0 THEN 900
70 CALL clbsht3xcentidegrees(RESULT%)
80 IF RESULT% <> -1050 THEN 900
90 CALL clbsht3xhundredthsrh(RESULT%)
100 IF RESULT% <> 5000 THEN 900
110 SCL%=19: SDA%=18: ADDRESS%=69
120 CALL clbsht3xsample(SCL%, SDA%, ADDRESS%, RESULT%)
130 IF RESULT% <> -3 THEN 900
140 CALL clbsht3xhundredthsrh(RESULT%)
150 IF RESULT% <> -1 THEN 900
800 PRINT "SENSOR OK"
810 END
900 PRINT "SENSOR ERROR"
910 END
990 DATA 0
