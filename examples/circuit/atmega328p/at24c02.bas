1 REM SPDX-License-Identifier: MIT
2 REM EEPROM offsets are 0 to 255. Write one byte, wait for programming, then read the same offset.
10 REM AT24C02 EEPROM
20 IF FNCircuitEepromWriteByte(19, 18, 80, 7, 91) <> 0 THEN GOTO 900
30 IF FNCircuitEepromReadByte(19, 18, 80, 7) <> 91 THEN GOTO 900
40 IF FNCircuitEepromReadByte(19, 18, 81, 7) <> -3 THEN GOTO 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
