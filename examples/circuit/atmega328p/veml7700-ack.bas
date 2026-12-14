1 REM SPDX-License-Identifier: MIT
10 REM Veml7700 snapshot
20 A%=19: B%=18: C%=16: CALL clbveml7700begin(A%, B%, C%, R%)
21 IF R% <> 0 THEN 900
30 A%=19: B%=18: C%=16: CALL clbveml7700sample(A%, B%, C%, R%)
31 IF R% <> 0 THEN 900
40 A%=0: CALL clbveml7700ambientbyte(A%, R%)
41 IF R% <> 64 THEN 920
50 A%=1: CALL clbveml7700ambientbyte(A%, R%)
51 IF R% <> 156 THEN 920
60 A%=1: CALL clbveml7700whitebyte(A%, R%)
61 IF R% <> 100 THEN 920
70 A%=19: B%=18: C%=0: CALL clbveml7700sample(A%, B%, C%, R%)
71 IF R% <> -1 THEN 920
80 A%=0: CALL clbveml7700ambientbyte(A%, R%)
81 IF R% <> -1 THEN 920
800 PRINT "SENSOR OK"
810 END
900 IF R% = -2 THEN 950
901 IF R% = -3 THEN 952
920 PRINT "SENSOR ERROR"
921 END
950 PRINT "SENSOR FAULT -2"
951 END
952 PRINT "SENSOR FAULT -3"
953 END
990 DATA 0
