10 REM Read 270 degrees and magnet magnitude
11 REM The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees.
20 result% = FNCircuitAngleRaw(6, 7)
21 IF result% <> 3072 THEN GOTO 920
30 result% = FNCircuitAngleFiltered(6, 7)
31 IF result% <> 3072 THEN GOTO 920
40 result% = FNCircuitAngleMagnitude(6, 7)
41 IF result% <> 3000 THEN GOTO 920
50 result% = FNCircuitAngleRaw(6, 5)
51 IF result% <> -1 THEN GOTO 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
