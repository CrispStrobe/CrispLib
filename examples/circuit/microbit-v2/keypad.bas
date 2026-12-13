10 REM micro:bit V2 rows P0/P1/P2/P8, columns P12/P13/P14/P16
12 IF FNCircuitKeypad4ScanColumns(12, 13, 14, 16) <> -1 THEN GOTO 900
14 IF FNCircuitKeypad4SetRows(0, 1, 2, 8) <> 0 THEN GOTO 900
16 IF FNCircuitKeypad4SetRows(0, 1, 2, 2) <> -1 THEN GOTO 900
20 key% = FNCircuitKeypad4ScanColumns(12, 13, 14, 16)
30 IF key% = -2 THEN GOTO 200
40 IF key% <> 10 THEN GOTO 900
50 IF FNCircuitKeypad4ScanColumns(12, 13, 14, 8) <> -1 THEN GOTO 900
60 IF FNCircuitKeypad4ScanColumns(12, 13, 14, 7) <> -1 THEN GOTO 900
70 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
80 key% = FNCircuitKeypad4ScanColumns(12, 13, 14, 16)
90 IF key% = 0 THEN GOTO 220
100 IF key% <> 10 THEN GOTO 900
110 PRINT "KEY HELD"
120 END
200 PRINT "MULTIPLE KEYS"
210 END
220 PRINT "KEY RELEASED"
230 END
900 PRINT "KEYPAD ERROR"
910 END
