1 REM SPDX-License-Identifier: MIT
10 REM Tcs34725 snapshot
20 result% = FNCircuitTcs34725Begin(14, 15, 41)
21 IF result% <> 0 THEN GOTO 900
30 result% = FNCircuitTcs34725Sample(14, 15, 41)
31 IF result% <> 0 THEN GOTO 900
40 result% = FNCircuitTcs34725ClearByte(0)
41 IF result% <> 80 THEN GOTO 920
50 result% = FNCircuitTcs34725ClearByte(1)
51 IF result% <> 195 THEN GOTO 920
60 result% = FNCircuitTcs34725BlueByte(1)
61 IF result% <> 255 THEN GOTO 920
70 result% = FNCircuitTcs34725Sample(14, 15, 0)
71 IF result% <> -1 THEN GOTO 920
80 result% = FNCircuitTcs34725ClearByte(0)
81 IF result% <> -1 THEN GOTO 920
800 PRINT "SENSOR OK"
810 END
900 IF result% = -7 THEN GOTO 930
901 IF result% = -8 THEN GOTO 932
910 GOTO 920
920 PRINT "SENSOR ERROR"
921 END
930 PRINT "SENSOR ID"
931 END
932 PRINT "SENSOR READY"
933 END
