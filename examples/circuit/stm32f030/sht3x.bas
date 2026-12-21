10 REM SPDX-License-Identifier: MIT
20 REM Pin arguments 0 and 1 map to STM32 PA0/PA1 or micro:bit V2 P0/P1. Addresses are seven-bit values.
30 REM Read -10.50 C and 50.00 percent RH. The second address has no device.
40 result% = FNCircuitSht3xSample(0, 1, 68)
50 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitSht3xCentidegrees
70 IF result% <> -1050 THEN GOTO 900
80 result% = FNCircuitSht3xHundredthsRH
90 IF result% <> 5000 THEN GOTO 900
100 result% = FNCircuitSht3xSample(0, 1, 69)
110 IF result% <> -3 THEN GOTO 900
120 result% = FNCircuitSht3xHundredthsRH
130 IF result% <> -1 THEN GOTO 900
140 PRINT "SENSOR OK"
150 END
900 PRINT "SENSOR ERROR"
910 END
