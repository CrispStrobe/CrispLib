1 REM SPDX-License-Identifier: MIT
10 REM Draw an X on the MAX7219
20 result% = FNCircuitMatrixSelect(13, 11, 10)
21 IF result% <> 0 THEN GOTO 920
30 result% = FNCircuitMatrixBegin(7)
31 IF result% <> 0 THEN GOTO 920
40 result% = FNCircuitMatrixRow(0, 129)
41 IF result% <> 0 THEN GOTO 920
50 result% = FNCircuitMatrixRow(1, 66)
51 IF result% <> 0 THEN GOTO 920
60 result% = FNCircuitMatrixRow(2, 36)
61 IF result% <> 0 THEN GOTO 920
70 result% = FNCircuitMatrixRow(3, 24)
71 IF result% <> 0 THEN GOTO 920
80 result% = FNCircuitMatrixRow(4, 24)
81 IF result% <> 0 THEN GOTO 920
90 result% = FNCircuitMatrixRow(5, 36)
91 IF result% <> 0 THEN GOTO 920
100 result% = FNCircuitMatrixRow(6, 66)
101 IF result% <> 0 THEN GOTO 920
110 result% = FNCircuitMatrixRow(7, 129)
111 IF result% <> 0 THEN GOTO 920
120 result% = FNCircuitMatrixRow(8, 255)
121 IF result% <> -1 THEN GOTO 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
