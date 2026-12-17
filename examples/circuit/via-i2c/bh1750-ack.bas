1 REM SPDX-License-Identifier: MIT
2 REM Combine the cached low and high bytes as low + 256 * high to get the light reading in lux.
10 REM Read both bytes of 40,000 lux
12 CALL clbviai2cinit(R%)
13 IF R% <> 0 THEN 920
20 A%=14: B%=15: C%=92: CALL clblightbegin(A%, B%, C%, R%)
21 IF R% <> 0 THEN 920
30 A%=14: B%=15: C%=92: CALL clblightsample(A%, B%, C%, R%)
31 IF R% <> 0 THEN 920
40 CALL clblightlowbyte(R%)
41 IF R% <> 64 THEN 920
50 CALL clblighthighbyte(R%)
51 IF R% <> 156 THEN 920
60 A%=14: B%=15: C%=0: CALL clblightsample(A%, B%, C%, R%)
61 IF R% <> -1 THEN 920
70 CALL clblightlowbyte(R%)
71 IF R% <> -1 THEN 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
950 DATA 0
