10 REM SPDX-License-Identifier: MIT
20 REM Pin arguments 0 and 1 map to STM32 PA0/PA1 or micro:bit V2 P0/P1. Addresses are seven-bit values.
30 REM Set 29 February 2024 at 12:34:56 and read back the running clock.
40 result% = FNCircuitDs1307Select(0, 1)
50 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitDs1307SetDateTime(2027, 2, 29, 0, 0, 0)
70 IF result% <> -1 THEN GOTO 900
80 result% = FNCircuitDs1307SetDateTime(2024, 2, 29, 12, 34, 56)
90 IF result% <> 0 THEN GOTO 900
120 result% = FNCircuitDs1307Sample(0, 1)
130 IF result% <> 0 THEN GOTO 900
140 result% = FNCircuitDs1307Field(4)
150 IF result% <> 29 THEN GOTO 900
160 result% = FNCircuitDs1307Field(2)
170 IF result% <> 12 THEN GOTO 900
180 result% = FNCircuitDs1307Halted
190 IF result% <> 0 THEN GOTO 900
200 PRINT "SENSOR OK"
210 END
900 PRINT "SENSOR ERROR"
910 END
