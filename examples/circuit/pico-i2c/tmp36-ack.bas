10 REM SPDX-License-Identifier: MIT
15 REM Read TMP36 millivolts through an MCP3008.
20 CALL clbrpinit(R%)
21 IF R% <> 0 THEN 900
30 A%=13: B%=11: C%=9: D%=12: CALL clbadcselect(A%, B%, C%, D%, R%)
31 IF R% <> 0 THEN 900
40 A%=0: B%=0: CALL clbtmp36millivolts(A%, B%, R%)
41 IF R% <> -1 THEN 900
50 A%=0: B%=3300: CALL clbtmp36millivolts(A%, B%, R%)
51 IF ((R% < 748) OR (R% > 751)) THEN 900
60 A%=100: CALL clbdelayms(A%, R%)
61 IF R% <> 0 THEN 900
70 A%=0: B%=3300: CALL clbtmp36millivolts(A%, B%, R%)
71 IF (R% <> 400) AND ((R% < 748) OR (R% > 751)) THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
