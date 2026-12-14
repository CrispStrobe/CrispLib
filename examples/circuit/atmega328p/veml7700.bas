1 REM SPDX-License-Identifier: MIT
10 REM Veml7700 snapshot
20 result% = FNCircuitVeml7700Begin(19, 18, 16)
21 IF result% <> 0 THEN GOTO 900
30 result% = FNCircuitVeml7700Sample(19, 18, 16)
31 IF result% <> 0 THEN GOTO 900
40 result% = FNCircuitVeml7700AmbientByte(0)
41 IF result% <> 64 THEN GOTO 920
50 result% = FNCircuitVeml7700AmbientByte(1)
51 IF result% <> 156 THEN GOTO 920
60 result% = FNCircuitVeml7700WhiteByte(1)
61 IF result% <> 100 THEN GOTO 920
70 result% = FNCircuitVeml7700Sample(19, 18, 0)
71 IF result% <> -1 THEN GOTO 920
80 result% = FNCircuitVeml7700AmbientByte(0)
81 IF result% <> -1 THEN GOTO 920
800 PRINT "SENSOR OK"
810 END
900 GOTO 920
910 GOTO 920
920 PRINT "SENSOR ERROR"
921 END
