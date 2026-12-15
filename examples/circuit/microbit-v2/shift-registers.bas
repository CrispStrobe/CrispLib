5 REM SPDX-License-Identifier: MIT
10 REM Shift registers and seven-segment digit
20 IF FNCircuitShift595Write(0, 13, 1, 165) <> 0 THEN GOTO 900
30 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
40 IF FNCircuitShift165Read(2, 13, 8) <> 165 THEN GOTO 900
50 IF FNCircuitSegment595Digit(0, 13, 1, 10) <> 0 THEN GOTO 900
60 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
70 IF FNCircuitSegment595Clear(0, 13, 1) <> 0 THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
