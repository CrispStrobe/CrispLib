10 REM SPDX-License-Identifier: MIT
20 REM Pico and Pico 2 use GP5 for SCL and GP4 for SDA. Addresses are seven-bit values.
30 REM Set GPA0 high, leave GPA1 pulled up, then clear GPA0 and read the port.
40 result% = FNCircuitMcp23017WritePort(5, 4, 32, 0, 1)
50 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitMcp23017ConfigurePort(5, 4, 32, 0, 254, 2)
70 IF result% <> 0 THEN GOTO 900
80 REM Let the weak pull-up settle before reading GPA1.
90 result% = FNCircuitDelayMs(2)
100 IF result% <> 0 THEN GOTO 900
110 result% = FNCircuitMcp23017ReadPort(5, 4, 32, 0)
120 IF result% <> 3 THEN GOTO 900
130 result% = FNCircuitMcp23017WritePort(5, 4, 32, 0, 0)
140 IF result% <> 0 THEN GOTO 900
150 result% = FNCircuitMcp23017ReadPort(5, 4, 32, 0)
160 IF result% <> 2 THEN GOTO 900
170 PRINT "SENSOR OK"
180 END
900 PRINT "SENSOR ERROR"
910 END
