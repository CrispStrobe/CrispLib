1 REM SPDX-License-Identifier: MIT
10 REM Mpu6050 snapshot
20 A%=0: B%=1: C%=104: CALL clbmpu6050begin(A%, B%, C%, R%)
21 IF R% <> 0 THEN 900
30 A%=0: B%=1: C%=104: CALL clbmpu6050sample(A%, B%, C%, R%)
31 IF R% <> 0 THEN 900
40 A%=1: CALL clbmpu6050accelxbyte(A%, R%)
41 IF R% <> 16 THEN 920
50 A%=1: CALL clbmpu6050accelybyte(A%, R%)
51 IF R% <> 224 THEN 920
60 A%=1: CALL clbmpu6050gyroybyte(A%, R%)
61 IF R% <> 25 THEN 920
70 A%=0: B%=1: C%=0: CALL clbmpu6050sample(A%, B%, C%, R%)
71 IF R% <> -1 THEN 920
80 A%=0: CALL clbmpu6050accelxbyte(A%, R%)
81 IF R% <> -1 THEN 920
800 R%=0: CALL clbsensorreport(R%)
810 END
900 CALL clbsensorreport(R%)
910 END
920 R%=1: CALL clbsensorreport(R%)
930 END
950 DATA 0
