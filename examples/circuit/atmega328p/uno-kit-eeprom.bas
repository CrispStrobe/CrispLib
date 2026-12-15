REM SPDX-License-Identifier: MIT
REM Reserve the last byte of the Uno's internal EEPROM for this example.
REM Open the serial monitor at 9600 baud, then reset to see it persist.
address% = FNCircuitUnoEepromLength - 1
before% = FNCircuitUnoEepromRead(address%)
PRINT "Previous "; before%
changed% = FNCircuitUnoEepromUpdate(address%, 7)
PRINT "Updated "; changed%
again% = FNCircuitUnoEepromUpdate(address%, 7)
PRINT "Repeated "; again%
PRINT "Current "; FNCircuitUnoEepromRead(address%)
END
