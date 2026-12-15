REM SPDX-License-Identifier: MIT
state% = FNCircuitMfrc522Begin
IF state% < 0 THEN PRINT "Reader setup failed "; state% : END
PRINT "Present one classroom tag. UID bytes below are decimal."
REPEAT
  state% = FNCircuitMfrc522Poll
  IF state% = 1 THEN
    PRINT "UID ";
    FOR octet% = 0 TO FNCircuitMfrc522UidLength - 1
      PRINT FNCircuitMfrc522UidByte(octet%); " ";
    NEXT
    PRINT "SAK "; FNCircuitMfrc522Sak
  ELSE
    IF state% < 0 THEN PRINT "Reader status "; state%
  ENDIF
  ignored% = FNCircuitKitWait(150)
UNTIL FALSE
