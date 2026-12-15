10 REM SPDX-License-Identifier: MIT
20 REM Compare 25% and 75% duty on the latch Q0 LED.
30 IF FNCircuitGpioOutput(8) <> 0 THEN GOTO 900
40 IF FNCircuitLedPulse(8, 25, 80, 2) <> 0 THEN GOTO 900
50 IF FNCircuitLedPulse(8, 75, 80, 2) <> 0 THEN GOTO 900
60 PRINT "GPIO OK"
70 END
900 PRINT "GPIO ERROR"
910 END
