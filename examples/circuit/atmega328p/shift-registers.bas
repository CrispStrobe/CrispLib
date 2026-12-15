5 REM SPDX-License-Identifier: MIT
10 REM Shift registers and seven-segment digit
20 IF FNCircuitShift595Write(6, 7, 8, 165) <> 0 THEN GOTO 900
30 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
40 IF FNCircuitShift165Read(18, 7, 10) <> 165 THEN GOTO 900
50 IF FNCircuitSegment595Digit(6, 7, 8, 10) <> 0 THEN GOTO 900
60 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
70 IF FNCircuitSegment595Clear(6, 7, 8) <> 0 THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
