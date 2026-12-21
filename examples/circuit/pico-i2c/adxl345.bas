10 REM SPDX-License-Identifier: MIT
20 REM Pico and Pico 2 use GP5 for SCL and GP4 for SDA. Addresses are seven-bit values.
30 REM Read signed X, Y and Z counts from one acceleration snapshot.
40 result% = FNCircuitAdxl345Begin(5, 4, 83)
50 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitDelayMs(10)
70 IF result% <> 0 THEN GOTO 900
80 result% = FNCircuitAdxl345Sample(5, 4, 83)
90 IF result% <> 0 THEN GOTO 900
100 result% = FNCircuitAdxl345Axis(0)
110 IF result% <> 64 THEN GOTO 900
120 result% = FNCircuitAdxl345Axis(1)
130 IF result% <> -128 THEN GOTO 900
140 result% = FNCircuitAdxl345Axis(2)
150 IF result% <> 256 THEN GOTO 900
160 PRINT "SENSOR OK"
170 END
900 PRINT "SENSOR ERROR"
910 END
