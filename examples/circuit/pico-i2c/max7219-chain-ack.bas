1 REM SPDX-License-Identifier: MIT
10 REM Draw different rows on the near and far MAX7219 panels
11 CALL clbrpinit(R%)
12 IF R% <> 0 THEN 920
20 A%=18: B%=19: C%=17: CALL clbmatrixselect(A%, B%, C%, R%)
21 IF R% <> 0 THEN 920
30 A%=4: B%=2: CALL clbmatrixpairbegin(A%, B%, R%)
31 IF R% <> 0 THEN 920
40 A%=0: B%=0: C%=65: CALL clbmatrixpairrow(A%, B%, C%, R%)
41 IF R% <> 0 THEN 920
50 A%=7: B%=2: C%=1: CALL clbmatrixpairrow(A%, B%, C%, R%)
51 IF R% <> 0 THEN 920
800 R%=0
810 GOTO 940
920 IF R% < 0 THEN 940
930 R%=-99
940 PRINT "BUS ";R%
941 END
950 DATA 0
