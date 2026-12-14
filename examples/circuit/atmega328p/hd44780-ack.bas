1 REM SPDX-License-Identifier: MIT
10 REM HD44780 16x2 LCD
20 A%=19: B%=18: C%=38: D%=1: CALL clblcd16begin(A%, B%, C%, D%, R%)
21 IF R% <> -3 THEN 900
30 A%=19: B%=18: C%=39: D%=1: CALL clblcd16begin(A%, B%, C%, D%, R%)
31 IF R% <> 0 THEN 900
40 CALL clblcd16clear(R%)
41 IF R% <> 0 THEN 900
50 A%=0: B%=0: CALL clblcd16cursor(A%, B%, R%)
51 IF R% <> 0 THEN 900
60 CALL clblcdcapture(R%)
61 IF R% <> 0 THEN 900
62 PRINT "HI"
63 CALL clblcdrestore(R%)
64 IF R% <> 0 THEN 900
80 A%=2: B%=1: CALL clblcd16cursor(A%, B%, R%)
81 IF R% <> 0 THEN 900
90 CALL clblcdcapture(R%)
91 IF R% <> 0 THEN 900
92 PRINT "OK"
93 CALL clblcdrestore(R%)
94 IF R% <> 0 THEN 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
950 DATA 0
