10 REM Move a servo to each endpoint
20 result% = FNCircuitServoPulse(3, 1, 12)
21 IF result% <> 0 THEN GOTO 920
30 result% = FNCircuitServoPulse(3, 2, 12)
31 IF result% <> 0 THEN GOTO 920
40 result% = FNCircuitServoPulse(3, 0, 12)
41 IF result% <> -1 THEN GOTO 920
50 result% = FNCircuitServoPulse(3, 2, 0)
51 IF result% <> -1 THEN GOTO 920
800 PRINT "SERVO OK"
810 END
920 PRINT "SERVO ERROR"
921 END
