10 REM Shift registers, seven-segment digit and TMP36
20 IF FNCircuitShift595Write(0, 2, 1, 165) <> 0 THEN GOTO 900
30 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
40 IF FNCircuitShift165Read(7, 2, 5) <> 165 THEN GOTO 900
50 IF FNCircuitSegment595Digit(0, 2, 1, 10) <> 0 THEN GOTO 900
60 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
70 IF FNCircuitSegment595Clear(0, 2, 1) <> 0 THEN GOTO 900
120 IF FNCircuitAdcSelect(2, 3, 6, 4) <> 0 THEN GOTO 900
130 IF FNCircuitTmp36Millivolts(0, 5000) <> 747 THEN GOTO 900
140 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
700 result% = FNCircuitTmp36Millivolts(0, 5000)
710 IF result% = 400 THEN GOTO 820
720 IF result% <> 747 THEN GOTO 900
800 PRINT "BUS OK"
810 END
820 PRINT "LIVE OK"
830 GOTO 800
900 PRINT "BUS ERROR"
910 END
