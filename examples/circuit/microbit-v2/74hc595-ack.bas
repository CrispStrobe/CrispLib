10 REM SPDX-License-Identifier: MIT
15 REM Send a bit pattern to eight LEDs.
30 A%=0: B%=13: C%=1: D%=165: CALL clbshift595write(A%, B%, C%, D%, R%)
31 IF R% <> 0 THEN 900
40 A%=0: B%=13: C%=1: D%=256: CALL clbshift595write(A%, B%, C%, D%, R%)
41 IF R% <> -1 THEN 900
800 STATUS%=0: CALL clbreport(STATUS%)
810 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
