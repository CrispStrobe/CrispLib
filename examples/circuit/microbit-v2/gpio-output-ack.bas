10 REM SPDX-License-Identifier: MIT
20 REM Switch the LED on P16 off and on.
50 A%=16: CALL clbgpiooutput(A%, R%)
60 IF R% <> 0 THEN 900
70 A%=16: B%=1: CALL clbgpiowrite(A%, B%, R%)
80 IF R% <> 0 THEN 900
90 A%=80: CALL clbdelayms(A%, R%)
100 IF R% <> 0 THEN 900
110 A%=16: B%=0: CALL clbgpiowrite(A%, B%, R%)
120 IF R% <> 0 THEN 900
130 A%=80: CALL clbdelayms(A%, R%)
140 IF R% <> 0 THEN 900
150 A%=16: B%=1: CALL clbgpiowrite(A%, B%, R%)
160 IF R% <> 0 THEN 900
170 STATUS%=0: CALL clbreport(STATUS%)
180 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
