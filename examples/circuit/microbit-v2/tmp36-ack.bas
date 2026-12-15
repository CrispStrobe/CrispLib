10 REM SPDX-License-Identifier: MIT
15 REM Read TMP36 millivolts through an MCP3008.
30 A%=13: B%=15: C%=16: D%=14: CALL clbadcselect(A%, B%, C%, D%, R%)
31 IF R% <> 0 THEN 900
40 A%=0: B%=0: CALL clbtmp36millivolts(A%, B%, R%)
41 IF R% <> -1 THEN 900
50 A%=0: B%=3300: CALL clbtmp36millivolts(A%, B%, R%)
51 IF ((R% < 748) OR (R% > 751)) THEN 900
60 A%=100: CALL clbdelayms(A%, R%)
61 IF R% <> 0 THEN 900
70 A%=0: B%=3300: CALL clbtmp36millivolts(A%, B%, R%)
71 IF (R% <> 400) AND ((R% < 748) OR (R% > 751)) THEN 900
800 STATUS%=0: CALL clbreport(STATUS%)
810 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
