10 REM SPDX-License-Identifier: MIT
20 REM PA0 is SCL, PA1 is SDA. Save ten bytes from offset 7 across three EEPROM pages.
30 IF FNCircuitEepromSelect(1, 0, 80) <> -1 THEN GOTO 900
40 IF FNCircuitEepromSelect(0, 1, 80) <> 0 THEN GOTO 900
50 IF FNCircuitEepromPut(0, 91) <> 0 THEN GOTO 900
60 IF FNCircuitEepromPut(1, 166) <> 0 THEN GOTO 900
70 IF FNCircuitEepromPut(2, 0) <> 0 THEN GOTO 900
80 IF FNCircuitEepromPut(3, 1) <> 0 THEN GOTO 900
90 IF FNCircuitEepromPut(4, 2) <> 0 THEN GOTO 900
100 IF FNCircuitEepromPut(5, 3) <> 0 THEN GOTO 900
110 IF FNCircuitEepromPut(6, 4) <> 0 THEN GOTO 900
120 IF FNCircuitEepromPut(7, 5) <> 0 THEN GOTO 900
130 IF FNCircuitEepromPut(8, 6) <> 0 THEN GOTO 900
140 IF FNCircuitEepromPut(9, 195) <> 0 THEN GOTO 900
150 IF FNCircuitEepromSave(7, 10) <> 0 THEN GOTO 900
160 IF FNCircuitEepromBytesCompleted <> 10 THEN GOTO 900
170 IF FNCircuitEepromPut(1, 0) <> 0 THEN GOTO 900
180 IF FNCircuitEepromLoad(7, 10) <> 0 THEN GOTO 900
190 IF FNCircuitEepromBytesCompleted <> 10 THEN GOTO 900
200 IF FNCircuitEepromGet(0) <> 91 THEN GOTO 900
210 IF FNCircuitEepromGet(1) <> 166 THEN GOTO 900
220 IF FNCircuitEepromGet(2) <> 0 THEN GOTO 900
230 IF FNCircuitEepromGet(3) <> 1 THEN GOTO 900
240 IF FNCircuitEepromGet(4) <> 2 THEN GOTO 900
250 IF FNCircuitEepromGet(5) <> 3 THEN GOTO 900
260 IF FNCircuitEepromGet(6) <> 4 THEN GOTO 900
270 IF FNCircuitEepromGet(7) <> 5 THEN GOTO 900
280 IF FNCircuitEepromGet(8) <> 6 THEN GOTO 900
290 IF FNCircuitEepromGet(9) <> 195 THEN GOTO 900
300 IF FNCircuitEepromSelect(0, 1, 82) <> 0 THEN GOTO 900
310 IF FNCircuitEepromLoad(7, 1) <> -3 THEN GOTO 900
320 IF FNCircuitEepromBytesCompleted <> 0 THEN GOTO 900
330 IF FNCircuitEepromGet(1) <> 166 THEN GOTO 900
340 PRINT "I2C OK"
350 END
900 PRINT "I2C ERROR"
910 END
