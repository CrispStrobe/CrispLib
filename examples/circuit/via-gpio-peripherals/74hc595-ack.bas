10 REM SPDX-License-Identifier: MIT
15 REM Send a bit pattern to eight LEDs.
20 CALL clbviainit(R%)
21 IF R% <> 0 THEN 900
30 A%=9: B%=8: C%=13: D%=165: CALL clbshift595write(A%, B%, C%, D%, R%)
31 IF R% <> 0 THEN 900
40 A%=9: B%=8: C%=13: D%=256: CALL clbshift595write(A%, B%, C%, D%, R%)
41 IF R% <> -1 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
