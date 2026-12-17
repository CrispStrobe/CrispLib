1 REM SPDX-License-Identifier: MIT
2 REM The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees.
10 REM Read 270 degrees and magnet magnitude
20 result% = FNCircuitAngleRaw(14, 15)
21 IF result% <> 3072 THEN GOTO 920
30 result% = FNCircuitAngleFiltered(14, 15)
31 IF result% <> 3072 THEN GOTO 920
40 result% = FNCircuitAngleMagnitude(14, 15)
41 IF result% <> 3000 THEN GOTO 920
50 result% = FNCircuitAngleRaw(14, 14)
51 IF result% <> -1 THEN GOTO 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
