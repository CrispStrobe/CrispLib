1 REM SPDX-License-Identifier: MIT
2 REM Write each page-aligned line directly to the OLED.
10 IF FNCircuitSh1106Begin(6, 7, &3C, 2) <> 0 THEN GOTO 900
20 IF FNCircuitOledFill(0) <> 0 THEN GOTO 900
30 IF FNCircuitOledText(0, 8, 1, "SH1106") <> 0 THEN GOTO 900
40 IF FNCircuitOledText(20, 24, 1, "OLED-READY") <> 0 THEN GOTO 900
50 IF FNCircuitOledText(126, 56, 1, "X") <> 0 THEN GOTO 900
70 PRINT "OLED OK"
80 END

900 PRINT "OLED ERROR"
910 END
