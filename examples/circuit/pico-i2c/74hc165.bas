10 REM SPDX-License-Identifier: MIT
11 REM The controller reads QH after using the active-low load pin to capture all eight inputs.
20 REM Read eight strapped parallel inputs.
30 result% = FNCircuitShift165Read(18, 7, 10)
31 IF result% <> 165 THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
