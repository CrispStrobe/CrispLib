1 REM SPDX-License-Identifier: MIT
2 REM The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees.
10 REM Read 270 degrees and magnet magnitude
12 CALL clbviai2cinit(R%)
13 IF R% <> 0 THEN 920
20 A%=14: B%=15: CALL clbangleraw(A%, B%, R%)
21 IF R% <> 3072 THEN 920
30 A%=14: B%=15: CALL clbanglefiltered(A%, B%, R%)
31 IF R% <> 3072 THEN 920
40 A%=14: B%=15: CALL clbanglemagnitude(A%, B%, R%)
41 IF R% <> 3000 THEN 920
50 A%=14: B%=14: CALL clbangleraw(A%, B%, R%)
51 IF R% <> -1 THEN 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
950 DATA 0
