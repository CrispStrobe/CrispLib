10 REM SPDX-License-Identifier: MIT
20 REM Compare 25% and 75% duty on the P16 LED.
50 A%=16: CALL clbgpiooutput(A%, R%)
60 IF R% <> 0 THEN 900
70 A%=16: B%=25: C%=80: D%=2: CALL clbledpulse(A%, B%, C%, D%, R%)
80 IF R% <> 0 THEN 900
90 A%=16: B%=75: C%=80: D%=2: CALL clbledpulse(A%, B%, C%, D%, R%)
100 IF R% <> 0 THEN 900
110 STATUS%=0: CALL clbreport(STATUS%)
120 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
