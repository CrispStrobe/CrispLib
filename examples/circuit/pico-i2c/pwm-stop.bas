10 REM SPDX-License-Identifier: MIT
20 REM Run three PWM cycles and check the LED stays off afterwards.
30 IF FNCircuitGpioOutput(13) <> 0 THEN GOTO 900
40 IF FNCircuitLedPulse(13, 50, 80, 3) <> 0 THEN GOTO 900
50 IF FNCircuitGpioRead(13) <> 0 THEN GOTO 900
60 IF FNCircuitDelayMs(80) <> 0 THEN GOTO 900
70 IF FNCircuitGpioRead(13) <> 0 THEN GOTO 900
80 PRINT "GPIO OK"
90 END
900 PRINT "GPIO ERROR"
910 END
