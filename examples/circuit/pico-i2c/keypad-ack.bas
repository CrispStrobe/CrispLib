10 REM SPDX-License-Identifier: MIT
15 REM Read the held 4×4 keypad key and scan it again.
20 CALL clbrpinit(R%)
21 IF R% <> 0 THEN 900
30 A%=2: B%=14: CALL clbkeypad4scan(A%, B%, R%)
31 IF R% <> 10 THEN 900
40 A%=2: B%=4: CALL clbkeypad4scan(A%, B%, R%)
41 IF R% <> -1 THEN 900
50 A%=100: CALL clbdelayms(A%, R%)
51 IF R% <> 0 THEN 900
60 A%=2: B%=14: CALL clbkeypad4scan(A%, B%, R%)
61 IF (R% <> 10) AND (R% <> 0) THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
