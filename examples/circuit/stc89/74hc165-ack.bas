10 REM SPDX-License-Identifier: MIT
15 REM Read eight strapped parallel inputs.
30 A%=7: B%=2: C%=5: CALL clbshift165read(A%, B%, C%, R%)
31 IF R% <> 165 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
