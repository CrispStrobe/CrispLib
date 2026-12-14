1 REM SPDX-License-Identifier: MIT
10 REM Sgp30 snapshot
20 A%=19: B%=18: C%=88: CALL clbsgp30sample(A%, B%, C%, R%)
21 IF R% <> 0 THEN 900
30 A%=0: CALL clbsgp30hydrogenbyte(A%, R%)
31 IF R% <> 0 THEN 920
40 A%=1: CALL clbsgp30hydrogenbyte(A%, R%)
41 IF R% <> 38 THEN 920
50 A%=1: CALL clbsgp30ethanolbyte(A%, R%)
51 IF R% <> 26 THEN 920
60 A%=19: B%=18: C%=0: CALL clbsgp30sample(A%, B%, C%, R%)
61 IF R% <> -1 THEN 920
70 A%=0: CALL clbsgp30hydrogenbyte(A%, R%)
71 IF R% <> -1 THEN 920
800 PRINT "SENSOR OK"
810 END
900 IF R% = -2 THEN 950
901 IF R% = -3 THEN 952
902 IF R% = -9 THEN 954
920 PRINT "SENSOR ERROR"
921 END
950 PRINT "SENSOR FAULT -2"
951 END
952 PRINT "SENSOR FAULT -3"
953 END
954 PRINT "SENSOR CRC"
955 END
990 DATA 0
