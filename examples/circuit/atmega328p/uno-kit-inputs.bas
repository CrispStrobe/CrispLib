10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitKeypadBegin(20) <> 0 THEN END
25 IF FNCircuitKeypadHold(80) <> 0 THEN END
30 IF FNCircuitEncoderBegin(4) <> 0 THEN END
40 oldbutton% = FNCircuitEncoderButton
50 IF FNCircuitKeypadScan = 0 THEN GOTO 100
60 FOR key% = 0 TO 15
70 state% = FNCircuitKeypadState(key%)
72 IF state% = 2 THEN PRINT "KEY "; FNCircuitKeypadChar(key%)
74 IF state% = 4 THEN PRINT "HOLD "; FNCircuitKeypadChar(key%)
80 NEXT
100 movement% = FNCircuitEncoderPoll
110 IF movement% <> 0 THEN PRINT "ENC "; FNCircuitEncoderPosition
120 button% = FNCircuitEncoderButton
130 IF button% <> oldbutton% THEN PRINT "SW "; button%
140 oldbutton% = button%
150 GOTO 50
