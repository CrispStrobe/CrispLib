10 REM SPDX-License-Identifier: MIT
20 REM Switch the LED on P1.7 off and on.
30 IF FNCircuitGpioOutput(7) <> 0 THEN GOTO 900
40 IF FNCircuitGpioWrite(7, 1) <> 0 THEN GOTO 900
50 IF FNCircuitDelayMs(80) <> 0 THEN GOTO 900
60 IF FNCircuitGpioWrite(7, 0) <> 0 THEN GOTO 900
70 IF FNCircuitDelayMs(80) <> 0 THEN GOTO 900
80 IF FNCircuitGpioWrite(7, 1) <> 0 THEN GOTO 900
90 PRINT "GPIO OK"
100 END
900 PRINT "GPIO ERROR"
910 END
