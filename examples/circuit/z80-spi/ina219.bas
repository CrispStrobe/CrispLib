1 REM SPDX-License-Identifier: MIT
2 REM The first signed code is the shunt drop in 10 microvolt steps. The other word is the raw bus register.
10 REM Ina219 snapshot
20 result% = FNCircuitIna219Begin(14, 15, 64)
21 IF result% <> 0 THEN GOTO 900
30 result% = FNCircuitIna219Sample(14, 15, 64)
31 IF result% <> 0 THEN GOTO 900
40 result% = FNCircuitIna219ShuntByte(0)
41 IF result% <> 30 THEN GOTO 920
50 result% = FNCircuitIna219ShuntByte(1)
51 IF result% <> 251 THEN GOTO 920
60 result% = FNCircuitIna219BusByte(1)
61 IF result% <> 37 THEN GOTO 920
70 result% = FNCircuitIna219Sample(14, 15, 0)
71 IF result% <> -1 THEN GOTO 920
80 result% = FNCircuitIna219ShuntByte(0)
81 IF result% <> -1 THEN GOTO 920
800 PRINT "SENSOR OK"
810 END
900 GOTO 920
910 GOTO 920
920 PRINT "SENSOR ERROR"
921 END
