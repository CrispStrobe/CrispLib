1 REM SPDX-License-Identifier: MIT
10 REM DS3231 clock
20 A%=19: B%=18: C%=60: CALL clbrtcsetsecond(A%, B%, C%, R%)
21 IF R% <> -1 THEN 900
30 A%=19: B%=18: C%=12: CALL clbrtcsetsecond(A%, B%, C%, R%)
31 IF R% <> 0 THEN 900
40 A%=19: B%=18: CALL clbrtcreadclock(A%, B%, R%)
41 IF R% <> 0 THEN 900
50 CALL clbrtcsecond(R%)
51 IF R% <> 12 THEN 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
950 DATA 0
