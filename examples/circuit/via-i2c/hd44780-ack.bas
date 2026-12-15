1 REM SPDX-License-Identifier: MIT
10 REM HD44780 16x2 LCD
12 CALL clbviai2cinit(R%)
13 IF R% <> 0 THEN 900
20 A%=14: B%=15: C%=38: D%=1: CALL clblcd16begin(A%, B%, C%, D%, R%)
21 IF R% <> -3 THEN 900
30 A%=14: B%=15: C%=39: D%=1: CALL clblcd16begin(A%, B%, C%, D%, R%)
31 IF R% <> 0 THEN 900
40 CALL clblcd16clear(R%)
41 IF R% <> 0 THEN 900
50 A%=0: B%=0: CALL clblcd16cursor(A%, B%, R%)
51 IF R% <> 0 THEN 900
60 MSG$="HI": CALL clblcd16text(MSG$, R%)
61 IF R% <> 0 THEN 900
80 A%=2: B%=1: CALL clblcd16cursor(A%, B%, R%)
81 IF R% <> 0 THEN 900
90 MSG$="OK": CALL clblcd16text(MSG$, R%)
91 IF R% <> 0 THEN 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
950 DATA 0
