10 REM SPDX-License-Identifier: MIT
11 REM The controller reads QH after using the active-low load pin to capture all eight inputs.
15 REM Read eight strapped parallel inputs.
30 A%=2: B%=13: C%=8: CALL clbshift165read(A%, B%, C%, R%)
31 IF R% <> 165 THEN 900
800 STATUS%=0: CALL clbreport(STATUS%)
810 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
