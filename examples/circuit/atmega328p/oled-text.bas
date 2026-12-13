1 REM SPDX-License-Identifier: MIT
2 REM Draw into the framebuffer before sending it to the display.
10 IF FNCircuitSsd1306Begin(19, 18, &3C) <> 0 THEN GOTO 900
20 IF FNCircuitOledFill(0) <> 0 THEN GOTO 900
30 IF FNCircuitOledText(4, 5, 1, "CRISPLIB") <> 0 THEN GOTO 900
40 IF FNCircuitOledText(20, 23, 1, "OLED-READY") <> 0 THEN GOTO 900
50 IF FNCircuitOledText(126, 61, 1, "X") <> 0 THEN GOTO 900
60 IF FNCircuitOledShow <> 0 THEN GOTO 900
70 PRINT "OLED OK"
80 END

900 PRINT "OLED ERROR"
910 END
