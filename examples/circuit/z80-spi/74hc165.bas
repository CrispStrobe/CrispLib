10 REM SPDX-License-Identifier: MIT
20 REM Read eight strapped parallel inputs.
30 result% = FNCircuitShift165Read(13, 8, 17)
31 IF result% <> 165 THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
