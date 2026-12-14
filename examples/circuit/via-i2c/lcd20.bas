1 REM SPDX-License-Identifier: MIT
2 REM Use the native 20x4 provider and address 0x27.
10 IF FNCircuitLcd20Begin(14, 15, &27, 1) <> 0 THEN GOTO 900
20 IF FNCircuitLcd20Clear <> 0 THEN GOTO 900
30 IF FNCircuitLcd20Cursor(0, 0) <> 0 THEN GOTO 900
40 IF FNCircuitLcd20Text("CRISPLIB") <> 0 THEN GOTO 900
50 IF FNCircuitLcd20Cursor(2, 1) <> 0 THEN GOTO 900
60 IF FNCircuitLcd20Text("READY") <> 0 THEN GOTO 900
70 IF FNCircuitLcd20Cursor(0, 2) <> 0 THEN GOTO 900
80 IF FNCircuitLcd20Text("ROW-THREE") <> 0 THEN GOTO 900
90 IF FNCircuitLcd20Cursor(15, 3) <> 0 THEN GOTO 900
100 IF FNCircuitLcd20Text("EDGE!") <> 0 THEN GOTO 900
110 PRINT "LCD OK"
120 END

900 PRINT "LCD ERROR"
910 END
