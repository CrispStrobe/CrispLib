1 REM SPDX-License-Identifier: MIT
2 REM The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees.
10 REM Read 270 degrees and magnet magnitude
20 A%=0: B%=1: CALL clbangleraw(A%, B%, R%)
21 IF R% <> 3072 THEN 920
30 A%=0: B%=1: CALL clbanglefiltered(A%, B%, R%)
31 IF R% <> 3072 THEN 920
40 A%=0: B%=1: CALL clbanglemagnitude(A%, B%, R%)
41 IF R% <> 3000 THEN 920
50 A%=0: B%=0: CALL clbangleraw(A%, B%, R%)
51 IF R% <> -1 THEN 920
800 R%=0: CALL clbbusreport(R%)
810 END
920 R%=1: CALL clbbusreport(R%)
921 END
950 DATA 0
