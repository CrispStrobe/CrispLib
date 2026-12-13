10 REM SPDX-License-Identifier: MIT
20 REM Pico shift registers, hexadecimal digit, keypad and TMP36
30 step% = 1
31 IF FNCircuitShift595Write(6, 7, 8, 165) <> 0 THEN GOTO 900
32 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
40 step% = 2
41 IF FNCircuitShift595Write(6, 7, 8, 256) <> -1 THEN GOTO 900
50 step% = 3
51 IF FNCircuitShift165Read(18, 7, 10) <> 165 THEN GOTO 900
60 step% = 4
61 IF FNCircuitSegment595Digit(6, 7, 8, 10) <> 0 THEN GOTO 900
64 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
70 step% = 5
71 IF FNCircuitSegment595Clear(6, 7, 8) <> 0 THEN GOTO 900
80 step% = 6
81 IF FNCircuitKeypad4Scan(2, 14) <> 10 THEN GOTO 900
90 step% = 7
91 IF FNCircuitKeypad4Scan(2, 4) <> -1 THEN GOTO 900
100 step% = 8
101 IF FNCircuitAdcSelect(13, 11, 9, 12) <> 0 THEN GOTO 900
110 step% = 9
111 voltage% = FNCircuitTmp36Millivolts(0, 3300)
112 IF voltage% < 748 OR voltage% > 751 THEN GOTO 900
120 step% = 10
121 IF FNCircuitDelayMs(100) <> 0 THEN GOTO 900
130 step% = 11
131 key% = FNCircuitKeypad4Scan(2, 14)
132 IF key% <> 0 AND key% <> 10 THEN GOTO 900
140 step% = 12
141 voltage% = FNCircuitTmp36Millivolts(0, 3300)
142 IF voltage% = 400 THEN GOTO 144
143 IF voltage% < 748 OR voltage% > 751 THEN GOTO 900
144 IF key% = 0 AND voltage% = 400 THEN PRINT "LIVE OK"
150 PRINT "BUS OK"
160 END
900 PRINT "BUS ERROR "; step%
910 END
