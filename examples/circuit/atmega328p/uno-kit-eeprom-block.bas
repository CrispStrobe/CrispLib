REM SPDX-License-Identifier: MIT
REM Reserve the last four EEPROM bytes for this exercise. Serial at 9600.
length% = FNCircuitUnoEepromLength
base% = length% - 4
PRINT "Empty "; FNCircuitUnoEepromBlockRead(length%, 0)
PRINT "Missing "; FNCircuitUnoEepromBlockUpdate(base%, 4)
ignored% = FNCircuitUnoEepromBlockPut(0, 41)
ignored% = FNCircuitUnoEepromBlockPut(1, 255)
ignored% = FNCircuitUnoEepromBlockPut(2, 7)
ignored% = FNCircuitUnoEepromBlockPut(3, 126)
PRINT "Outside "; FNCircuitUnoEepromBlockUpdate(length% - 1, 2)
status% = FNCircuitUnoEepromBlockUpdate(base%, 4)
PRINT "Changed "; status%
PRINT "Written prefix "; FNCircuitUnoEepromBlockProgress
IF status% < 0 THEN END
status% = FNCircuitUnoEepromBlockRead(base%, 4)
PRINT "Read "; status%
PRINT "Read prefix "; FNCircuitUnoEepromBlockProgress
FOR i% = 0 TO 3
  PRINT FNCircuitUnoEepromBlockGet(i%)
NEXT
IF status% < 0 THEN END
PRINT "Unchanged "; FNCircuitUnoEepromBlockUpdate(base%, 4)
END
