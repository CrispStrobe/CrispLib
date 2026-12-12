10 REM SPDX-License-Identifier: MIT
20 REM Check the named SPI and I2C device functions.
30 IF FNCircuitAdcReadSingle(0) <> -1 THEN GOTO 900
40 IF FNCircuitMatrixSelect(13, 15, 11) <> -1 THEN GOTO 900
50 IF FNCircuitMatrixSelect(13, 15, 19) <> -1 THEN GOTO 900
60 IF FNCircuitMatrixSelect(13, 15, 12) <> 0 THEN GOTO 900
70 IF FNCircuitAdcReadSingle(0) <> -1 THEN GOTO 900
80 IF FNCircuitMatrixBegin(16) <> -1 THEN GOTO 900
90 IF FNCircuitMatrixBegin(7) <> 0 THEN GOTO 900
100 IF FNCircuitMatrixRow(10, 8) <> -1 THEN GOTO 900
110 IF FNCircuitMatrixTest(1) <> 0 THEN GOTO 900
120 IF FNCircuitMatrixTest(0) <> 0 THEN GOTO 900
130 IF FNCircuitMatrixRow(0, 129) <> 0 THEN GOTO 900
140 IF FNCircuitMatrixRow(1, 66) <> 0 THEN GOTO 900
150 IF FNCircuitMatrixRow(2, 36) <> 0 THEN GOTO 900
160 IF FNCircuitMatrixRow(3, 24) <> 0 THEN GOTO 900
170 IF FNCircuitMatrixRow(4, 24) <> 0 THEN GOTO 900
180 IF FNCircuitMatrixRow(5, 36) <> 0 THEN GOTO 900
190 IF FNCircuitMatrixRow(6, 66) <> 0 THEN GOTO 900
200 IF FNCircuitMatrixRow(7, 129) <> 0 THEN GOTO 900
210 IF FNCircuitAdcSelect(13, 15, 16, 14) <> 0 THEN GOTO 900
220 IF FNCircuitAdcReadSingle(8) <> -1 THEN GOTO 900
230 IF FNCircuitAdcReadSingle(0) <> 512 THEN GOTO 900
240 IF FNCircuitAdcReadSingle(1) <> 0 THEN GOTO 900
250 IF FNCircuitAdcReadSingle(2) <> 1023 THEN GOTO 900
260 IF FNCircuitAdcReadSingle(3) <> 767 THEN GOTO 900
270 IF FNCircuitAdcReadSingle(7) <> 1023 THEN GOTO 900
280 IF FNCircuitAdcReadDifferential(0) <> 512 THEN GOTO 900
290 IF FNCircuitAdcReadDifferential(1) <> 0 THEN GOTO 900
300 IF FNCircuitLightLowByte() <> -1 THEN GOTO 900
310 IF FNCircuitLightBegin(0, 1, 35) <> -3 THEN GOTO 900
320 IF FNCircuitLightBegin(0, 1, 92) <> 0 THEN GOTO 900
330 IF FNCircuitLightSample(0, 1, 92) <> 0 THEN GOTO 900
340 IF FNCircuitLightLowByte() <> 64 THEN GOTO 900
350 IF FNCircuitLightHighByte() <> 156 THEN GOTO 900
360 IF FNCircuitLightSample(0, 1, 35) <> -3 THEN GOTO 900
370 IF FNCircuitLightLowByte() <> -1 THEN GOTO 900
380 IF FNCircuitAngleRaw(0, 1) <> 3072 THEN GOTO 900
390 IF FNCircuitAngleFiltered(0, 1) <> 3072 THEN GOTO 900
400 IF FNCircuitAngleMagnetStatus(0, 1) <> 32 THEN GOTO 900
410 IF FNCircuitAngleGain(0, 1) <> 128 THEN GOTO 900
420 IF FNCircuitAngleMagnitude(0, 1) <> 3000 THEN GOTO 900
430 IF FNCircuitOledPageBegin(0, 1, 61) <> -3 THEN GOTO 900
440 IF FNCircuitOledPageBegin(0, 1, 60) <> 0 THEN GOTO 900
450 IF FNCircuitOledPageWrite(0, 1, 60, 8, 0, 17) <> -1 THEN GOTO 900
460 IF FNCircuitOledPageWrite(0, 1, 60, 2, 124, 24) <> 0 THEN GOTO 900
470 IF FNCircuitOledPageWrite(0, 1, 60, 2, 125, 36) <> 0 THEN GOTO 900
480 IF FNCircuitOledPageWrite(0, 1, 60, 2, 126, 66) <> 0 THEN GOTO 900
490 IF FNCircuitOledPageWrite(0, 1, 60, 2, 127, 129) <> 0 THEN GOTO 900
500 IF FNCircuitOledPageWrite(0, 1, 60, 7, 127, 165) <> 0 THEN GOTO 900
600 PRINT "BUS OK"
610 END
900 PRINT "BUS ERROR"
910 END
