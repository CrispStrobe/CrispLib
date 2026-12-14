1 REM SPDX-License-Identifier: MIT
10 REM Draw a small glyph and set the last display byte
11 SCL%=5: SDA%=4: CALL clbi2cinit(SCL%, SDA%, R%)
12 IF R% <> 0 THEN 920
20 A%=5: B%=4: C%=60: CALL clboledpagebegin(A%, B%, C%, R%)
21 IF R% <> 0 THEN 920
30 A%=5: B%=4: C%=60: D%=0: E%=10: F%=126: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
31 IF R% <> 0 THEN 920
40 A%=5: B%=4: C%=60: D%=0: E%=11: F%=9: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
41 IF R% <> 0 THEN 920
50 A%=5: B%=4: C%=60: D%=0: E%=12: F%=9: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
51 IF R% <> 0 THEN 920
60 A%=5: B%=4: C%=60: D%=0: E%=13: F%=9: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
61 IF R% <> 0 THEN 920
70 A%=5: B%=4: C%=60: D%=0: E%=14: F%=126: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
71 IF R% <> 0 THEN 920
80 A%=5: B%=4: C%=60: D%=7: E%=127: F%=165: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
81 IF R% <> 0 THEN 920
90 A%=5: B%=4: C%=60: D%=8: E%=0: F%=1: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
91 IF R% <> -1 THEN 920
800 R%=0
810 GOTO 940
920 IF R% < 0 THEN 940
930 R%=-99
940 PRINT "BUS ";R%
941 END
950 DATA 0
