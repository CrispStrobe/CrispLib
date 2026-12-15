10 REM SPDX-License-Identifier: MIT
20 REM Run three PWM cycles and check the LED stays off afterwards.
50 A%=16: CALL clbgpiooutput(A%, R%)
60 IF R% <> 0 THEN 900
70 A%=16: B%=50: C%=80: D%=3: CALL clbledpulse(A%, B%, C%, D%, R%)
80 IF R% <> 0 THEN 900
90 A%=16: CALL clbgpioread(A%, R%)
100 IF R% <> 0 THEN 900
110 A%=80: CALL clbdelayms(A%, R%)
120 IF R% <> 0 THEN 900
130 A%=16: CALL clbgpioread(A%, R%)
140 IF R% <> 0 THEN 900
150 STATUS%=0: CALL clbreport(STATUS%)
160 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
