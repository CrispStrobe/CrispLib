10 REM SPDX-License-Identifier: MIT
20 REM Uno and Nano use A5 (19) for SCL and A4 (18) for SDA. Addresses are seven-bit values.
30 REM Set a running clock before midnight on 28 February 2024 and read the leap day.
40 result% = FNCircuitDs1307Select(19, 18)
50 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitDs1307SetDateTime(2027, 2, 29, 0, 0, 0)
70 IF result% <> -1 THEN GOTO 900
80 result% = FNCircuitDs1307SetDateTime(2024, 2, 28, 23, 59, 59)
90 IF result% <> 0 THEN GOTO 900
100 result% = FNCircuitDelayMs(1000)
110 IF result% <> 0 THEN GOTO 900
120 result% = FNCircuitDs1307Sample(19, 18)
130 IF result% <> 0 THEN GOTO 900
140 result% = FNCircuitDs1307Field(4)
150 IF result% <> 29 THEN GOTO 900
160 result% = FNCircuitDs1307Field(2)
170 IF result% <> 0 THEN GOTO 900
180 result% = FNCircuitDs1307Halted
190 IF result% <> 0 THEN GOTO 900
200 PRINT "SENSOR OK"
210 END
900 PRINT "SENSOR ERROR"
910 END
