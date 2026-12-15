5 REM SPDX-License-Identifier MIT
10 REM Shift registers and seven-segment digit
11 CALL clbviainit(R%)
12 IF R% <> 0 THEN 900
20 A%=9: B%=8: C%=13: D%=165: CALL clbshift595write(A%, B%, C%, D%, R%)
21 IF R% <> 0 THEN 900
30 A%=100: CALL clbdelayms(A%, R%)
31 IF R% <> 0 THEN 900
40 A%=15: B%=8: C%=14: CALL clbshift165read(A%, B%, C%, R%)
41 IF R% <> 165 THEN 900
50 A%=9: B%=8: C%=13: D%=10: CALL clbsegment595digit(A%, B%, C%, D%, R%)
51 IF R% <> 0 THEN 900
60 A%=100: CALL clbdelayms(A%, R%)
61 IF R% <> 0 THEN 900
70 A%=9: B%=8: C%=13: CALL clbsegment595clear(A%, B%, C%, R%)
71 IF R% <> 0 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
