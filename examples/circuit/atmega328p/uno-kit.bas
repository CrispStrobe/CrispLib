10 REM SPDX-License-Identifier: MIT
20 REM 5461AS and 74HC595 on the ATmega328P kit pin map
30 IF FNCircuitSevenSegmentBegin(0, 1) <> 0 THEN END
40 IF FNCircuitSevenSegmentNumber(123, 2, 0) <> 0 THEN END
50 ignored% = FNCircuitSevenSegmentBrightness(70)
60 PRINT "DISPLAY 1.23"
70 ignored% = FNCircuitSevenSegmentRefresh
80 GOTO 70
