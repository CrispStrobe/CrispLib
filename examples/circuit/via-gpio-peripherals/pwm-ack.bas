10 REM SPDX-License-Identifier: MIT
20 REM Compare 25% and 75% duty on the PB3 LED.
30 CALL clbviainit(R%)
40 IF R% <> 0 THEN 900
50 A%=11: CALL clbgpiooutput(A%, R%)
60 IF R% <> 0 THEN 900
70 A%=11: B%=25: C%=80: D%=2: CALL clbledpulse(A%, B%, C%, D%, R%)
80 IF R% <> 0 THEN 900
90 A%=11: B%=75: C%=80: D%=2: CALL clbledpulse(A%, B%, C%, D%, R%)
100 IF R% <> 0 THEN 900
110 PRINT "GPIO OK"
120 END
900 PRINT "GPIO ERROR"
910 END
950 DATA 0
