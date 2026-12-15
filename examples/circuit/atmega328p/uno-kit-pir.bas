10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitPirBegin(7, 60) <> 0 THEN PRINT "PIR setup failed": END
30 ready% = 0
40 event% = FNCircuitPirPoll
50 IF event% < 0 THEN PRINT "PIR poll failed": END
60 IF ready% = 0 AND FNCircuitPirReady = 1 THEN PRINT "READY "; FNCircuitPirLevel
70 ready% = FNCircuitPirReady
80 IF event% = 1 THEN PRINT "START"
90 IF event% = 2 THEN PRINT "END"
100 ignored% = FNCircuitKitWait(10)
110 GOTO 40
