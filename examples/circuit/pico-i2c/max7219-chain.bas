1 REM SPDX-License-Identifier: MIT
10 REM Draw different rows on the near and far MAX7219 panels
20 result% = FNCircuitMatrixSelect(18, 19, 17)
21 IF result% <> 0 THEN GOTO 920
30 result% = FNCircuitMatrixPairBegin(4, 2)
31 IF result% <> 0 THEN GOTO 920
40 result% = FNCircuitMatrixPairRow(0, 0, 65)
41 IF result% <> 0 THEN GOTO 920
50 result% = FNCircuitMatrixPairRow(7, 2, 1)
51 IF result% <> 0 THEN GOTO 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
