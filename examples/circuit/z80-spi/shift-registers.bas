5 REM SPDX-License-Identifier: MIT
10 REM Shift registers and seven-segment digit
20 IF FNCircuitShift595Write(9, 8, 16, 165) <> 0 THEN GOTO 900
30 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
40 IF FNCircuitShift165Read(13, 8, 17) <> 165 THEN GOTO 900
50 IF FNCircuitSegment595Digit(9, 8, 16, 10) <> 0 THEN GOTO 900
60 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
70 IF FNCircuitSegment595Clear(9, 8, 16) <> 0 THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
