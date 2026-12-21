10 REM SPDX-License-Identifier: MIT
20 REM Pin arguments 0 and 1 map to STM32 PA0/PA1 or micro:bit V2 P0/P1. Addresses are seven-bit values.
30 REM The fixture is at -10.5 C. Wait and retry only when the thermometer reports conversion is pending (-8).
40 SCL%=0: SDA%=1: ADDRESS%=72
50 CALL clbds1621start(SCL%, SDA%, ADDRESS%, RESULT%)
60 IF RESULT% <> 0 THEN 900
70 CALL clbds1621sample(SCL%, SDA%, ADDRESS%, RESULT%)
71 IF RESULT% <> -8 THEN 120
80 MILLISECONDS%=1000
90 CALL clbdelayms(MILLISECONDS%, RESULT%)
91 IF RESULT% <> 0 THEN 900
100 SCL%=0: SDA%=1: ADDRESS%=72
110 CALL clbds1621sample(SCL%, SDA%, ADDRESS%, RESULT%)
120 IF RESULT% <> 0 THEN 900
130 CALL clbds1621halfdegrees(RESULT%)
140 IF RESULT% <> -21 THEN 900
150 SCL%=0: SDA%=1: ADDRESS%=72
160 CALL clbds1621stop(SCL%, SDA%, ADDRESS%, RESULT%)
170 IF RESULT% <> 0 THEN 900
800 RESULT%=0: CALL clbreport(RESULT%)
810 END
900 RESULT%=1: CALL clbreport(RESULT%)
910 END
990 DATA 0
