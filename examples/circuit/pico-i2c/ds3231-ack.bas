1 REM SPDX-License-Identifier: MIT
10 REM DS3231 clock
11 SCL%=5: SDA%=4: CALL clbi2cinit(SCL%, SDA%, R%)
12 IF R% <> 0 THEN 900
20 A%=5: B%=4: C%=60: CALL clbrtcsetsecond(A%, B%, C%, R%)
21 IF R% <> -1 THEN 900
30 A%=5: B%=4: C%=12: CALL clbrtcsetsecond(A%, B%, C%, R%)
31 IF R% <> 0 THEN 900
40 A%=5: B%=4: CALL clbrtcreadclock(A%, B%, R%)
41 IF R% <> 0 THEN 900
50 CALL clbrtcsecond(R%)
51 IF R% <> 12 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
