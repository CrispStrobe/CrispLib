10 REM SPDX-License-Identifier: MIT
20 REM Show hexadecimal A, clear the digit, then restore A.
30 result% = FNCircuitSegment595Digit(9, 8, 13, 10)
31 IF result% <> 0 THEN GOTO 900
40 result% = FNCircuitSegment595Digit(9, 8, 13, 16)
41 IF result% <> -1 THEN GOTO 900
50 result% = FNCircuitDelayMs(100)
51 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitSegment595Clear(9, 8, 13)
61 IF result% <> 0 THEN GOTO 900
70 result% = FNCircuitSegment595Digit(9, 8, 13, 10)
71 IF result% <> 0 THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
