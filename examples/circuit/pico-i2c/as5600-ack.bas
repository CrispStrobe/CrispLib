1 REM SPDX-License-Identifier: MIT
2 REM The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees.
10 REM Read 270 degrees and magnet magnitude
11 SCL%=5: SDA%=4: CALL clbi2cinit(SCL%, SDA%, R%)
12 IF R% <> 0 THEN 920
20 A%=5: B%=4: CALL clbangleraw(A%, B%, R%)
21 IF R% <> 3072 THEN 920
30 A%=5: B%=4: CALL clbanglefiltered(A%, B%, R%)
31 IF R% <> 3072 THEN 920
40 A%=5: B%=4: CALL clbanglemagnitude(A%, B%, R%)
41 IF R% <> 3000 THEN 920
50 A%=5: B%=5: CALL clbangleraw(A%, B%, R%)
51 IF R% <> -1 THEN 920
800 R%=0
810 GOTO 940
920 IF R% < 0 THEN 940
930 R%=-99
940 PRINT "BUS ";R%
941 END
950 DATA 0
