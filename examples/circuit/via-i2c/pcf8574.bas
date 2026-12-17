1 REM SPDX-License-Identifier: MIT
2 REM A 1 releases the pin for input. A 0 drives the pin low. Read back the levels at the pins.
10 REM PCF8574 expander
20 IF FNCircuitPcf8574Write(14, 15, 32, 251) <> 0 THEN GOTO 900
30 IF FNCircuitPcf8574Read(14, 15, 32) <> 250 THEN GOTO 900
40 IF FNCircuitPcf8574Read(14, 15, 33) <> -3 THEN GOTO 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
