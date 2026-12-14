1 REM SPDX-License-Identifier: MIT
10 REM Draw a small glyph and set the last display byte
20 result% = FNCircuitOledPageBegin(19, 18, 60)
21 IF result% <> 0 THEN GOTO 920
30 result% = FNCircuitOledPageWrite(19, 18, 60, 0, 10, 126)
31 IF result% <> 0 THEN GOTO 920
40 result% = FNCircuitOledPageWrite(19, 18, 60, 0, 11, 9)
41 IF result% <> 0 THEN GOTO 920
50 result% = FNCircuitOledPageWrite(19, 18, 60, 0, 12, 9)
51 IF result% <> 0 THEN GOTO 920
60 result% = FNCircuitOledPageWrite(19, 18, 60, 0, 13, 9)
61 IF result% <> 0 THEN GOTO 920
70 result% = FNCircuitOledPageWrite(19, 18, 60, 0, 14, 126)
71 IF result% <> 0 THEN GOTO 920
80 result% = FNCircuitOledPageWrite(19, 18, 60, 7, 127, 165)
81 IF result% <> 0 THEN GOTO 920
90 result% = FNCircuitOledPageWrite(19, 18, 60, 8, 0, 1)
91 IF result% <> -1 THEN GOTO 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
