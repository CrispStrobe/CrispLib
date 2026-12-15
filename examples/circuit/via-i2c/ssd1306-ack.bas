1 REM SPDX-License-Identifier: MIT
10 REM Draw a small glyph and set the last display byte
12 CALL clbviai2cinit(R%)
13 IF R% <> 0 THEN 920
20 A%=14: B%=15: C%=60: CALL clboledpagebegin(A%, B%, C%, R%)
21 IF R% <> 0 THEN 920
30 A%=14: B%=15: C%=60: D%=0: E%=10: F%=126: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
31 IF R% <> 0 THEN 920
40 A%=14: B%=15: C%=60: D%=0: E%=11: F%=9: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
41 IF R% <> 0 THEN 920
50 A%=14: B%=15: C%=60: D%=0: E%=12: F%=9: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
51 IF R% <> 0 THEN 920
60 A%=14: B%=15: C%=60: D%=0: E%=13: F%=9: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
61 IF R% <> 0 THEN 920
70 A%=14: B%=15: C%=60: D%=0: E%=14: F%=126: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
71 IF R% <> 0 THEN 920
80 A%=14: B%=15: C%=60: D%=7: E%=127: F%=165: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
81 IF R% <> 0 THEN 920
90 A%=14: B%=15: C%=60: D%=8: E%=0: F%=1: CALL clboledpagewrite(A%, B%, C%, D%, E%, F%, R%)
91 IF R% <> -1 THEN 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
950 DATA 0
