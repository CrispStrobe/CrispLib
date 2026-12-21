10 REM SPDX-License-Identifier: MIT
20 REM Uno and Nano use A5 (19) for SCL and A4 (18) for SDA. Addresses are seven-bit values.
30 REM The fixture is at -10.5 C. Read the result in half-degrees after conversion.
40 result% = FNCircuitDs1621Start(19, 18, 72)
50 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitDelayMs(1000)
70 IF result% <> 0 THEN GOTO 900
80 result% = FNCircuitDs1621Sample(19, 18, 72)
90 IF result% <> 0 THEN GOTO 900
100 result% = FNCircuitDs1621HalfDegrees
110 IF result% <> -21 THEN GOTO 900
120 result% = FNCircuitDs1621Stop(19, 18, 72)
130 IF result% <> 0 THEN GOTO 900
140 PRINT "SENSOR OK"
150 END
900 PRINT "SENSOR ERROR"
910 END
