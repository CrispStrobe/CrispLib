10 REM SPDX-License-Identifier: MIT
20 REM Read the held 4×4 keypad key and scan it again.
30 result% = FNCircuitKeypad4Scan(2, 14)
31 IF result% <> 10 THEN GOTO 900
40 result% = FNCircuitKeypad4Scan(2, 4)
41 IF result% <> -1 THEN GOTO 900
50 result% = FNCircuitDelayMs(100)
51 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitKeypad4Scan(2, 14)
61 IF (result% <> 10) AND (result% <> 0) THEN GOTO 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
