1 REM SPDX-License-Identifier: MIT
10 REM Draw an X on the MAX7219
11 CALL clbrpinit(R%)
12 IF R% <> 0 THEN 920
20 A%=18: B%=19: C%=17: CALL clbmatrixselect(A%, B%, C%, R%)
21 IF R% <> 0 THEN 920
30 A%=7: CALL clbmatrixbegin(A%, R%)
31 IF R% <> 0 THEN 920
40 A%=0: B%=129: CALL clbmatrixrow(A%, B%, R%)
41 IF R% <> 0 THEN 920
50 A%=1: B%=66: CALL clbmatrixrow(A%, B%, R%)
51 IF R% <> 0 THEN 920
60 A%=2: B%=36: CALL clbmatrixrow(A%, B%, R%)
61 IF R% <> 0 THEN 920
70 A%=3: B%=24: CALL clbmatrixrow(A%, B%, R%)
71 IF R% <> 0 THEN 920
80 A%=4: B%=24: CALL clbmatrixrow(A%, B%, R%)
81 IF R% <> 0 THEN 920
90 A%=5: B%=36: CALL clbmatrixrow(A%, B%, R%)
91 IF R% <> 0 THEN 920
100 A%=6: B%=66: CALL clbmatrixrow(A%, B%, R%)
101 IF R% <> 0 THEN 920
110 A%=7: B%=129: CALL clbmatrixrow(A%, B%, R%)
111 IF R% <> 0 THEN 920
120 A%=8: B%=255: CALL clbmatrixrow(A%, B%, R%)
121 IF R% <> -1 THEN 920
800 R%=0
810 GOTO 940
920 IF R% < 0 THEN 940
930 R%=-99
940 PRINT "BUS ";R%
941 END
950 DATA 0
