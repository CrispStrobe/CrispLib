1 REM SPDX-License-Identifier: MIT
10 REM DS3231 clock
12 CALL clbviai2cinit(R%)
13 IF R% <> 0 THEN 900
20 A%=14: B%=15: C%=60: CALL clbrtcsetsecond(A%, B%, C%, R%)
21 IF R% <> -1 THEN 900
30 A%=14: B%=15: C%=12: CALL clbrtcsetsecond(A%, B%, C%, R%)
31 IF R% <> 0 THEN 900
40 A%=14: B%=15: CALL clbrtcreadclock(A%, B%, R%)
41 IF R% <> 0 THEN 900
50 CALL clbrtcsecond(R%)
51 IF R% <> 12 THEN 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
950 DATA 0
