10 REM SPDX-License-Identifier: MIT
15 REM Show hexadecimal A, clear the digit, then restore A.
30 A%=0: B%=13: C%=1: D%=10: CALL clbsegment595digit(A%, B%, C%, D%, R%)
31 IF R% <> 0 THEN 900
40 A%=0: B%=13: C%=1: D%=16: CALL clbsegment595digit(A%, B%, C%, D%, R%)
41 IF R% <> -1 THEN 900
50 A%=100: CALL clbdelayms(A%, R%)
51 IF R% <> 0 THEN 900
60 A%=0: B%=13: C%=1: CALL clbsegment595clear(A%, B%, C%, R%)
61 IF R% <> 0 THEN 900
70 A%=0: B%=13: C%=1: D%=10: CALL clbsegment595digit(A%, B%, C%, D%, R%)
71 IF R% <> 0 THEN 900
800 STATUS%=0: CALL clbreport(STATUS%)
810 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
