10 REM SPDX-License-Identifier: MIT
20 REM Pin arguments 0 and 1 map to STM32 PA0/PA1 or micro:bit V2 P0/P1. Addresses are seven-bit values.
30 REM The fixture is at -10.5 C. Wait and retry only when the thermometer reports conversion is pending (-8).
40 result% = FNCircuitDs1621Start(0, 1, 72)
50 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitDs1621Sample(0, 1, 72)
61 IF result% <> -8 THEN GOTO 90
70 result% = FNCircuitDelayMs(1000)
71 IF result% <> 0 THEN GOTO 900
80 result% = FNCircuitDs1621Sample(0, 1, 72)
90 IF result% <> 0 THEN GOTO 900
100 result% = FNCircuitDs1621HalfDegrees
110 IF result% <> -21 THEN GOTO 900
120 result% = FNCircuitDs1621Stop(0, 1, 72)
130 IF result% <> 0 THEN GOTO 900
140 PRINT "SENSOR OK"
150 END
900 PRINT "SENSOR ERROR"
910 END
