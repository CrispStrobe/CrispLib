1 REM SPDX-License-Identifier: MIT
2 REM Combine the cached low and high bytes as low + 256 * high to get the light reading in lux.
10 REM Read both bytes of 40,000 lux
11 SCL%=5: SDA%=4: CALL clbi2cinit(SCL%, SDA%, R%)
12 IF R% <> 0 THEN 920
20 A%=5: B%=4: C%=92: CALL clblightbegin(A%, B%, C%, R%)
21 IF R% <> 0 THEN 920
30 A%=5: B%=4: C%=92: CALL clblightsample(A%, B%, C%, R%)
31 IF R% <> 0 THEN 920
40 CALL clblightlowbyte(R%)
41 IF R% <> 64 THEN 920
50 CALL clblighthighbyte(R%)
51 IF R% <> 156 THEN 920
60 A%=5: B%=4: C%=0: CALL clblightsample(A%, B%, C%, R%)
61 IF R% <> -1 THEN 920
70 CALL clblightlowbyte(R%)
71 IF R% <> -1 THEN 920
800 R%=0
810 GOTO 940
920 IF R% < 0 THEN 940
930 R%=-99
940 PRINT "BUS ";R%
941 END
950 DATA 0
