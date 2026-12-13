10 REM SPDX-License-Identifier: MIT
20 A%=0: B%=2: C%=1: D%=165: CALL clbshift595write(A%, B%, C%, D%, RESULT%)
21 IF RESULT% <> 0 THEN 900
30 A%=0: B%=2: C%=1: D%=256: CALL clbshift595write(A%, B%, C%, D%, RESULT%)
31 IF RESULT% <> -1 THEN 900
40 A%=100: CALL clbdelayms(A%, RESULT%)
41 IF RESULT% <> 0 THEN 900
50 A%=7: B%=2: C%=5: CALL clbshift165read(A%, B%, C%, RESULT%)
51 IF RESULT% <> 165 THEN 900
60 A%=0: B%=2: C%=1: D%=10: CALL clbsegment595digit(A%, B%, C%, D%, RESULT%)
61 IF RESULT% <> 0 THEN 900
70 A%=100: CALL clbdelayms(A%, RESULT%)
71 IF RESULT% <> 0 THEN 900
80 A%=0: B%=2: C%=1: CALL clbsegment595clear(A%, B%, C%, RESULT%)
81 IF RESULT% <> 0 THEN 900
90 A%=2: B%=3: C%=6: D%=4: CALL clbadcselect(A%, B%, C%, D%, RESULT%)
91 IF RESULT% <> 0 THEN 900
100 A%=0: B%=0: CALL clbtmp36millivolts(A%, B%, RESULT%)
101 IF RESULT% <> -1 THEN 900
110 A%=0: B%=3300: CALL clbtmp36millivolts(A%, B%, RESULT%)
111 IF RESULT% < 748 THEN 900
112 IF RESULT% > 751 THEN 900
120 A%=100: CALL clbdelayms(A%, RESULT%)
121 IF RESULT% <> 0 THEN 900
700 A%=0: B%=3300: CALL clbtmp36millivolts(A%, B%, RESULT%)
710 IF RESULT% = 400 THEN 820
720 IF RESULT% = 748 THEN 800
730 IF RESULT% = 751 THEN 800
760 GOTO 900
800 STATUS%=0: CALL clbreport(STATUS%)
810 END
820 STATUS%=2: CALL clbreport(STATUS%)
830 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
