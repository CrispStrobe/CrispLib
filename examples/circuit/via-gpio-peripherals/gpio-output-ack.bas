10 REM SPDX-License-Identifier: MIT
20 REM Switch the LED on PB3 off and on.
30 CALL clbviainit(R%)
40 IF R% <> 0 THEN 900
50 A%=11: CALL clbgpiooutput(A%, R%)
60 IF R% <> 0 THEN 900
70 A%=11: B%=1: CALL clbgpiowrite(A%, B%, R%)
80 IF R% <> 0 THEN 900
90 A%=80: CALL clbdelayms(A%, R%)
100 IF R% <> 0 THEN 900
110 A%=11: B%=0: CALL clbgpiowrite(A%, B%, R%)
120 IF R% <> 0 THEN 900
130 A%=80: CALL clbdelayms(A%, R%)
140 IF R% <> 0 THEN 900
150 A%=11: B%=1: CALL clbgpiowrite(A%, B%, R%)
160 IF R% <> 0 THEN 900
170 PRINT "GPIO OK"
180 END
900 PRINT "GPIO ERROR"
910 END
950 DATA 0
