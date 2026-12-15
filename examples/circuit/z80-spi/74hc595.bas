10 REM SPDX-License-Identifier: MIT
20 REM Send a bit pattern to eight LEDs.
30 result% = FNCircuitShift595Write(9, 8, 16, 165)
31 IF result% <> 0 THEN GOTO 900
40 result% = FNCircuitShift595Write(9, 8, 16, 256)
41 IF result% <> -1 THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
