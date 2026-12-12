10 REM SPDX-License-Identifier: MIT
20 REM Uno R3 and classic Nano: A5 is SCL, A4 is SDA.
30 status% = FNCircuitPcf8574Write(19, 18, 32, 251)
40 IF status% <> -2 THEN 80
50 IF FNCircuitDelayMs(5) <> 0 THEN 910
60 status% = FNCircuitPcf8574Write(19, 18, 32, 251)
70 IF status% = -2 THEN 900
80 IF status% <> 0 THEN 910
100 IF FNCircuitPcf8574Read(19, 18, 32) <> 251 THEN 910
110 IF FNCircuitPcf8574Read(19, 18, 33) <> -3 THEN 910
120 IF FNCircuitLcd16Begin(19, 18, 39, 1) <> 0 THEN 910
130 IF FNCircuitLcd16Clear <> 0 THEN 910
140 IF FNCircuitLcd16Cursor(0, 0) <> 0 THEN 910
150 IF FNCircuitLcd16Text("CRISP") <> 0 THEN 910
160 IF FNCircuitLcd16Cursor(2, 1) <> 0 THEN 910
170 IF FNCircuitLcd16Text("OK") <> 0 THEN 910
180 IF FNCircuitRtcSetSecond(19, 18, 12) <> 0 THEN 910
190 IF FNCircuitRtcReadClock(19, 18) <> 0 THEN 910
200 IF FNCircuitRtcSecond <> 12 THEN 910
210 IF FNCircuitRtcTemperatureCode(19, 18) <> 471 THEN 910
220 IF FNCircuitDacWrite(19, 18, 97, 3072) <> 0 THEN 910
230 IF FNCircuitDacRead(19, 18, 97) <> 3072 THEN 910
240 IF FNCircuitEepromWriteByte(19, 18, 80, 255, 195) <> 0 THEN 910
250 IF FNCircuitEepromReadByte(19, 18, 80, 255) <> 195 THEN 910
260 IF FNCircuitEepromWriteByte(19, 18, 81, 255, 166) <> 0 THEN 910
270 IF FNCircuitEepromReadByte(19, 18, 81, 255) <> 255 THEN 910
600 PRINT "I2C OK"
610 END
900 PRINT "I2C HELD"
905 END
910 PRINT "I2C ERROR"
920 END
