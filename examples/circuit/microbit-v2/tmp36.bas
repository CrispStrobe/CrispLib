10 REM SPDX-License-Identifier: MIT
20 REM Read TMP36 millivolts through an MCP3008.
30 result% = FNCircuitAdcSelect(13, 15, 16, 14)
31 IF result% <> 0 THEN GOTO 900
40 result% = FNCircuitTmp36Millivolts(0, 0)
41 IF result% <> -1 THEN GOTO 900
50 result% = FNCircuitTmp36Millivolts(0, 3300)
51 IF ((result% < 748) OR (result% > 751)) THEN GOTO 900
60 result% = FNCircuitDelayMs(100)
61 IF result% <> 0 THEN GOTO 900
70 result% = FNCircuitTmp36Millivolts(0, 3300)
71 IF (result% <> 400) AND ((result% < 748) OR (result% > 751)) THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
