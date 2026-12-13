10 REM Shift registers, seven-segment digit, and TMP36
20 IF FNCircuitShift595Write(9, 8, 16, 165) <> 0 THEN GOTO 900
30 IF FNCircuitShift595Write(9, 8, 16, 256) <> -1 THEN GOTO 900
40 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
50 IF FNCircuitShift165Read(13, 8, 17) <> 165 THEN GOTO 900
60 IF FNCircuitSegment595Digit(9, 8, 16, 10) <> 0 THEN GOTO 900
70 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
80 IF FNCircuitSegment595Clear(9, 8, 16) <> 0 THEN GOTO 900
90 IF FNCircuitAdcSelect(8, 9, 11, 12) <> 0 THEN GOTO 900
100 IF FNCircuitTmp36Millivolts(0, 0) <> -1 THEN GOTO 900
110 IF FNCircuitTmp36Millivolts(0, 5000) <> 747 THEN GOTO 900
120 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
700 result% = FNCircuitTmp36Millivolts(0, 5000)
710 IF result% = 400 THEN GOTO 820
720 IF result% <> 747 THEN GOTO 900
800 PRINT "BUS OK"
810 END
820 PRINT "LIVE OK"
830 GOTO 800
900 PRINT "BUS ERROR"
910 END
