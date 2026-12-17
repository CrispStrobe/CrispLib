10 REM SPDX-License-Identifier: MIT
11 REM The controller reads QH after using the active-low load pin to capture all eight inputs.
15 REM Read eight strapped parallel inputs.
20 CALL clbviainit(R%)
21 IF R% <> 0 THEN 900
30 A%=15: B%=8: C%=14: CALL clbshift165read(A%, B%, C%, R%)
31 IF R% <> 165 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
